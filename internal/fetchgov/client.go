package fetchgov

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"gorelay/internal/acquisition"
)

type Config struct {
	Policy           acquisition.Policy
	MaxBodyBytes     int64
	RespectRobots    bool
	RobotsTTL        time.Duration
	RequestsPerSec   float64
	Burst            int
	CircuitThreshold int
	CircuitCooldown  time.Duration
	UserAgent        string
	AuthProfiles     map[string]AuthProfile
	Renderer         PageRenderer
	ReplayUpstream   string
	ReplayDomains    []string
	RequesterFactory func(policy acquisition.Policy) (Requester, error)
}

func DefaultConfig() Config {
	return Config{
		MaxBodyBytes:     DefaultMaxBodyBytes,
		RespectRobots:    true,
		RobotsTTL:        DefaultRobotsTTL,
		RequestsPerSec:   DefaultRequestsPerSec,
		Burst:            DefaultBurst,
		CircuitThreshold: DefaultCircuitThreshold,
		CircuitCooldown:  DefaultCircuitCooldown,
		UserAgent:        "gorelay",
	}
}

// LoadAuthProfilesFromJSON parses GORELAY_AUTH_PROFILES_JSON as either a JSON
// array of AuthProfile objects or a name-keyed JSON map.
func LoadAuthProfilesFromJSON(raw string) (map[string]AuthProfile, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	profiles := make(map[string]AuthProfile)
	if strings.HasPrefix(raw, "[") {
		var list []AuthProfile
		if err := json.Unmarshal([]byte(raw), &list); err != nil {
			return nil, fmt.Errorf("parse GORELAY_AUTH_PROFILES_JSON array: %w", err)
		}
		for _, p := range list {
			name := strings.TrimSpace(p.Name)
			if name == "" {
				continue
			}
			p.Name = name
			profiles[name] = p
		}
		return profiles, nil
	}
	var mapped map[string]AuthProfile
	if err := json.Unmarshal([]byte(raw), &mapped); err != nil {
		return nil, fmt.Errorf("parse GORELAY_AUTH_PROFILES_JSON object: %w", err)
	}
	for k, p := range mapped {
		name := strings.TrimSpace(p.Name)
		if name == "" {
			name = strings.TrimSpace(k)
		}
		if name == "" {
			continue
		}
		p.Name = name
		profiles[name] = p
	}
	return profiles, nil
}

// ConfigFromEnv builds a SafeClient Config from standard GORELAY_* environment
// variables so server, worker, and lua-runner enforce identical governance.
func ConfigFromEnv() (Config, error) {
	cfg := DefaultConfig()
	cfg.RespectRobots = !strings.EqualFold(strings.TrimSpace(os.Getenv("GORELAY_RESPECT_ROBOTS")), "false")
	if rawProfiles := strings.TrimSpace(os.Getenv("GORELAY_AUTH_PROFILES_JSON")); rawProfiles != "" {
		profiles, err := LoadAuthProfilesFromJSON(rawProfiles)
		if err != nil {
			return cfg, err
		}
		cfg.AuthProfiles = profiles
	}
	if socket := strings.TrimSpace(os.Getenv("GORELAY_BROWSER_SOCKET")); socket != "" {
		renderer, err := newUnixPageRenderer(socket)
		if err != nil {
			return cfg, err
		}
		cfg.Renderer = renderer
	} else if sidecarURL := strings.TrimSpace(os.Getenv("GORELAY_BROWSER_CDP_URL")); sidecarURL != "" {
		renderer, err := NewHTTPPageRenderer(sidecarURL, os.Getenv("GORELAY_BROWSER_CDP_TOKEN"), 2)
		if err != nil {
			return cfg, fmt.Errorf("init browser sidecar renderer: %w", err)
		}
		cfg.Renderer = renderer
	}
	if up := strings.TrimRight(strings.TrimSpace(os.Getenv("GORELAY_REPLAY_UPSTREAM")), "/"); up != "" {
		allow := strings.TrimSpace(os.Getenv("GORELAY_ALLOW_REPLAY"))
		if !strings.EqualFold(allow, "true") && allow != "1" {
			return cfg, fmt.Errorf("GORELAY_REPLAY_UPSTREAM requires explicit GORELAY_ALLOW_REPLAY=1")
		}
		parsedUp, pErr := url.Parse(up)
		if pErr != nil || !isLoopbackReplayHost(parsedUp.Hostname()) {
			return cfg, fmt.Errorf("GORELAY_REPLAY_UPSTREAM must target loopback or host.docker.internal, got %q", up)
		}
		if rawDomains := strings.TrimSpace(os.Getenv("GORELAY_REPLAY_DOMAINS")); rawDomains != "" {
			cfg.ReplayUpstream = up
			for _, d := range strings.Split(rawDomains, ",") {
				if ld := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(d), ".")); ld != "" {
					cfg.ReplayDomains = append(cfg.ReplayDomains, ld)
				}
			}
		}
	}
	return cfg, nil
}

func (c *SafeClient) HasIsolatedBrowser() bool {
	if iso, ok := c.cfg.Renderer.(interface{ IsolatedBrowser() bool }); ok {
		return iso.IsolatedBrowser()
	}
	return false
}

// SafeClient enforces shared SSRF, robots.txt, rate-limit, circuit-breaker,
// content-type, payload-size, and AuthProfile rules across all acquisition modes.
type SafeClient struct {
	cfg       Config
	robots    *RobotsCache
	governor  *DomainGovernor
	mu        sync.Mutex
	profiles  map[string]AuthProfile
	requester Requester
}

func NewSafeClient(cfg Config) (*SafeClient, error) {
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "gorelay"
	}
	if cfg.RequesterFactory == nil {
		replayUp := strings.TrimRight(strings.TrimSpace(cfg.ReplayUpstream), "/")
		replayDoms := append([]string(nil), cfg.ReplayDomains...)
		maxBytes := cfg.MaxBodyBytes
		cfg.RequesterFactory = func(p acquisition.Policy) (Requester, error) {
			pub, err := acquisition.NewPublicFetcher(p)
			if err != nil {
				return nil, err
			}
			if replayUp != "" && len(replayDoms) > 0 {
				tmo := p.Timeout
				if tmo <= 0 {
					tmo = 15 * time.Second
				}
				return &domainReplayRequester{
					upstreamBase: replayUp,
					domains:      replayDoms,
					public:       pub,
					maxBytes:     maxBytes,
					client:       &http.Client{Timeout: tmo},
				}, nil
			}
			return pub, nil
		}
	}
	pol := cfg.Policy
	if pol.MaxBodyBytes <= 0 || pol.MaxBodyBytes > cfg.MaxBodyBytes {
		pol.MaxBodyBytes = cfg.MaxBodyBytes
	}
	if pol.Timeout <= 0 {
		pol.Timeout = 15 * time.Second
	}
	profiles := make(map[string]AuthProfile, len(cfg.AuthProfiles))
	for k, v := range cfg.AuthProfiles {
		p, err := normalizeAuthProfile(k, v)
		if err != nil {
			return nil, err
		}
		if _, exists := profiles[p.Name]; exists {
			return nil, fmt.Errorf("duplicate auth profile id %q", p.Name)
		}
		profiles[p.Name] = p
	}
	req, err := cfg.RequesterFactory(pol)
	if err != nil {
		return nil, err
	}
	return &SafeClient{
		cfg:       cfg,
		robots:    NewRobotsCache(cfg.RobotsTTL, cfg.UserAgent),
		governor:  NewDomainGovernor(cfg.RequestsPerSec, cfg.Burst, cfg.CircuitThreshold, cfg.CircuitCooldown),
		profiles:  profiles,
		requester: req,
	}, nil
}

func (c *SafeClient) Close() {
	if c.requester != nil {
		c.requester.Close()
	}
}

func (c *SafeClient) RegisterAuthProfile(p AuthProfile) error {
	p, err := normalizeAuthProfile(p.Name, p)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.profiles == nil {
		c.profiles = make(map[string]AuthProfile)
	}
	c.profiles[p.Name] = p
	return nil
}

type AuthProfileInfo struct {
	ID      string   `json:"id"`
	Domains []string `json:"domains"`
}

func (c *SafeClient) AuthProfileInfo() []AuthProfileInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]AuthProfileInfo, 0, len(c.profiles))
	for id, p := range c.profiles {
		out = append(out, AuthProfileInfo{ID: id, Domains: append([]string(nil), p.AllowedHosts...)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (c *SafeClient) Fetch(ctx context.Context, req FetchRequest) (acquisition.Response, error) {
	parsed, err := url.Parse(strings.TrimSpace(req.URL))
	if err != nil || parsed.Hostname() == "" {
		return acquisition.Response{}, &GovernanceError{Code: ErrCodeSSRFBlocked, Message: "invalid HTTP(S) target URL", Err: err}
	}
	host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if err := checkAllowedDomains(host, req.AllowedDomains); err != nil {
		return acquisition.Response{}, err
	}

	opts := acquisition.RequestOptions{
		Method:    req.Method,
		URL:       parsed.String(),
		Headers:   cloneStringMap(req.Headers),
		Body:      req.Body,
		Stateless: req.Stateless,
	}
	if opts.Method == "" {
		opts.Method = http.MethodGet
	}

	if req.AuthProfile != "" {
		profile, err := c.scopedProfile(req.AuthProfile, parsed)
		if err != nil {
			return acquisition.Response{}, err
		}
		if err := profile.apply(&opts, parsed); err != nil {
			return acquisition.Response{}, err
		}
	}

	var crawlDelay time.Duration
	if c.cfg.RespectRobots {
		delay, robotsErr := c.robots.Check(ctx, c.requester, parsed)
		if robotsErr != nil {
			var ge *GovernanceError
			if errors.As(robotsErr, &ge) && ge.Code == ErrCodeRateLimited {
				c.governor.RecordBlock(host, ge)
			}
			return acquisition.Response{}, robotsErr
		}
		crawlDelay = delay
	}

	if err := c.governor.AllowAndWait(ctx, host, crawlDelay); err != nil {
		return acquisition.Response{}, err
	}

	resp, err := c.requester.FetchRequest(ctx, opts)
	if opts.Credentials != nil {
		opts.Credentials.CleanReceipt(&resp)
		err = opts.Credentials.CleanError(err)
		if opts.Credentials.ContainsSecret(resp.Body) ||
			(resp.OriginalBody != nil && opts.Credentials.ContainsSecret(string(resp.OriginalBody))) {
			return acquisition.Response{}, &GovernanceError{Code: ErrCodeAuthRequired, Host: host,
				Message: "upstream response contains a configured credential"}
		}
	}
	if err != nil {
		if errors.Is(err, acquisition.ErrNotAllowed) {
			return acquisition.Response{}, &GovernanceError{Code: ErrCodeSSRFBlocked, Message: err.Error(), Host: host, Err: err}
		}
		if strings.Contains(err.Error(), "exceeds") && strings.Contains(err.Error(), "byte limit") {
			return resp, &GovernanceError{Code: ErrCodeBodyTooLarge, Message: err.Error(), Host: host, Err: err}
		}
		return resp, err
	}

	if ct := resp.Receipt.Headers["content-type"]; ct != "" {
		if ctErr := ValidateContentTypeWithBody(ct, resp.Body); ctErr != nil {
			if ge, ok := ctErr.(*GovernanceError); ok {
				ge.Host = host
			}
			return acquisition.Response{}, ctErr
		}
	}

	if int64(len(resp.Body)) > c.cfg.MaxBodyBytes {
		return acquisition.Response{}, &GovernanceError{
			Code:    ErrCodeBodyTooLarge,
			Message: fmt.Sprintf("response body %d exceeds %d byte cap", len(resp.Body), c.cfg.MaxBodyBytes),
			Host:    host,
		}
	}

	if ge := ClassifyResponse(resp, host); ge != nil {
		c.governor.RecordBlock(host, ge)
		return resp, ge
	}
	c.governor.RecordSuccess(host)
	return resp, nil
}

func (c *SafeClient) Render(ctx context.Context, req RenderRequest) (RenderResult, error) {
	parsed, err := url.Parse(strings.TrimSpace(req.URL))
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return RenderResult{}, &GovernanceError{Code: ErrCodeSSRFBlocked, Message: "invalid HTTP(S) target URL", Err: err}
	}
	if err := acquisition.CheckPublicURL(parsed); err != nil {
		return RenderResult{}, &GovernanceError{Code: ErrCodeSSRFBlocked, Message: err.Error(), Host: parsed.Hostname(), Err: err}
	}
	host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if err := checkAllowedDomains(host, req.AllowedDomains); err != nil {
		return RenderResult{}, err
	}
	if c.cfg.RespectRobots {
		if _, err := c.robots.Check(ctx, c.requester, parsed); err != nil {
			return RenderResult{}, err
		}
	}
	if err := c.governor.AllowAndWaitBrowser(ctx, host); err != nil {
		return RenderResult{}, err
	}
	if c.cfg.Renderer == nil {
		return RenderResult{}, &GovernanceError{
			Code:    ErrCodeRendererUnavailable,
			Message: "external CDP sidecar renderer is not configured",
			Host:    host,
		}
	}
	res, err := c.cfg.Renderer.RenderAndSniff(ctx, req)
	if err != nil {
		return res, err
	}
	if res.BlockedReason != "" {
		ge := &GovernanceError{Code: ErrCodeChallengeBlocked, Message: res.BlockedReason, Host: host}
		c.governor.RecordBrowserBlock(host, ge)
		return res, ge
	}
	if IsCaptchaHTML("text/html", res.HTML) {
		ge := &GovernanceError{Code: ErrCodeChallengeBlocked, Message: "browser returned a challenge page", Host: host}
		c.governor.RecordBrowserBlock(host, ge)
		return RenderResult{}, ge
	}
	if int64(len(res.HTML)) > c.cfg.MaxBodyBytes {
		return RenderResult{}, &GovernanceError{Code: ErrCodeBodyTooLarge, Message: "rendered body exceeds the configured size limit", Host: host}
	}
	c.governor.RecordSuccess(host)
	return res, nil
}

// HTTPPageRenderer connects to an optional external CDP/Playwright Sidecar with
// strict concurrency bounding via semaphore.
type HTTPPageRenderer struct {
	endpoint string
	socket   string
	token    string
	client   *http.Client
	slots    chan struct{}
}

func newUnixPageRenderer(socket string) (*HTTPPageRenderer, error) {
	info, err := os.Stat(socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("GORELAY_BROWSER_SOCKET must reference the running sidecar's Unix socket")
	}
	renderer, err := NewHTTPPageRenderer("http://browser-sidecar", "", 2)
	if err != nil {
		return nil, err
	}
	renderer.socket = socket
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	renderer.client.Transport = &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", socket)
	}}
	renderer.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return renderer, nil
}

func NewHTTPPageRenderer(endpoint, token string, maxConcurrent int) (*HTTPPageRenderer, error) {
	endpoint = strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if endpoint == "" {
		return nil, fmt.Errorf("sidecar endpoint is required")
	}
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	return &HTTPPageRenderer{
		endpoint: endpoint,
		token:    token,
		client:   &http.Client{Timeout: 30 * time.Second},
		slots:    make(chan struct{}, maxConcurrent),
	}, nil
}

func (r *HTTPPageRenderer) IsolatedBrowser() bool {
	return r != nil && r.socket != ""
}

func (r *HTTPPageRenderer) RenderAndSniff(ctx context.Context, in RenderRequest) (RenderResult, error) {
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	case <-ctx.Done():
		return RenderResult{}, ctx.Err()
	}
	if r.socket != "" {
		// The browser protocol carries a target and a wait policy only.
		in.Headers = nil
		in.AllowedDomains = nil
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return RenderResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint+"/render", bytes.NewReader(payload))
	if err != nil {
		return RenderResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return RenderResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var errBody struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&errBody)
		if msg := strings.TrimSpace(errBody.Error); msg != "" {
			return RenderResult{}, fmt.Errorf("sidecar renderer returned HTTP %d: %s", resp.StatusCode, msg)
		}
		return RenderResult{}, fmt.Errorf("sidecar renderer returned HTTP %d", resp.StatusCode)
	}
	var out RenderResult
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32*1024*1024)).Decode(&out); err != nil {
		return RenderResult{}, err
	}
	return out, nil
}

func isGovernanceBlock(err error) bool {
	var ge *GovernanceError
	return errors.As(err, &ge)
}

func checkAllowedDomains(host string, allowed []string) error {
	if len(allowed) == 0 {
		return nil
	}
	for _, d := range allowed {
		ld := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(d), "."))
		if ld == "" {
			continue
		}
		if host == ld || strings.HasSuffix(host, "."+ld) {
			return nil
		}
	}
	return &GovernanceError{
		Code:    ErrCodeSSRFBlocked,
		Message: fmt.Sprintf("host %q is outside granted allowed_domains", host),
		Host:    host,
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func isLoopbackReplayHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(host, ".")))
	return h == "127.0.0.1" || h == "localhost" || h == "::1" || h == "host.docker.internal"
}

type domainReplayRequester struct {
	upstreamBase string
	domains      []string
	public       Requester
	maxBytes     int64
	client       *http.Client
}

func (r *domainReplayRequester) matchesHost(host string) bool {
	for _, d := range r.domains {
		if host == d || strings.HasSuffix(host, "."+d) {
			return true
		}
	}
	return false
}

func (r *domainReplayRequester) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	parsed, err := url.Parse(strings.TrimSpace(opts.URL))
	if err != nil || !r.matchesHost(strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))) {
		return r.public.FetchRequest(ctx, opts)
	}
	method := opts.Method
	if method == "" {
		method = http.MethodGet
	}
	var bodyReader io.Reader
	if opts.Body != "" {
		bodyReader = strings.NewReader(opts.Body)
	}
	target := r.upstreamBase + "/_replay?url=" + url.QueryEscape(opts.URL)
	req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
	if err != nil {
		return acquisition.Response{}, err
	}
	req.Header.Set("X-Gorelay-Target-Url", opts.URL)
	for k, v := range opts.Headers {
		req.Header.Set(k, v)
	}
	t0 := time.Now()
	client := r.client
	if opts.Credentials != nil {
		replay := *client
		replay.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
		client = &replay
	}
	resp, err := client.Do(req)
	if err != nil {
		return acquisition.Response{}, err
	}
	defer resp.Body.Close()

	limit := r.maxBytes
	if limit <= 0 {
		limit = DefaultMaxBodyBytes
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return acquisition.Response{}, err
	}
	if int64(len(raw)) > limit {
		return acquisition.Response{}, fmt.Errorf("response body exceeds %d byte limit", limit)
	}
	hdrs := make(map[string]string)
	for k, vals := range resp.Header {
		if len(vals) > 0 {
			hdrs[strings.ToLower(k)] = vals[0]
		}
	}
	out := acquisition.Response{
		Receipt: acquisition.Receipt{
			Method:       method,
			RequestedURL: opts.URL,
			URL:          opts.URL,
			Status:       resp.StatusCode,
			Bytes:        int64(len(raw)),
			FetchedAt:    time.Now().UTC(),
			DurationMS:   time.Since(t0).Milliseconds(),
			Headers:      hdrs,
		},
	}
	out.SetHTTPBody(raw)
	return out, nil
}

func (r *domainReplayRequester) Close() {
	if r.public != nil {
		r.public.Close()
	}
}
