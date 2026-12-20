package probe

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/publicsuffix"
	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/fetchgov"
)

// Compact Lua runtime contract (< 350 tokens) returned by probe_source so host
// agents write valid gopher-lua connectors on the first pass.
const CompactLuaContract = `Sandbox globals: TARGET_URL (string), PARAMS (table).
Functions:
- http_request({url=..., method="GET", headers={...}, body="..."}) -> {ok, status, final_url, body, headers, error?}
  error can be a table, not a string: convert it before concatenation.
  Cookie is stripped from custom headers by credential scope; use the shared cookie jar (hit the site root first) or an auth_profile.
- http_render(url[, wait_selector]) -> html, err (CDP sidecar; raw rendered DOM, often MBs - SPA shells only)
- json_decode(str) -> table | feed_parse(xml) -> {{id,title,link,published,summary,author,categories}}
- html_select(html, item_css, {field="css"|"css@attr"|"@attr"}) -> ARRAY of row tables (iterate with ipairs; no .rows field)
- html_find(html, css) | html_find_all(html, css) | html_attr_all(html, css, attr) | clean_text(str) | url_resolve(base, rel) | urlencode(str)
  urlencode is required whenever a value is concatenated into a request URL; an unencoded space breaks it and multi-word searches return 0 rows.
- checkpoint.get() -> cursor_table|nil | checkpoint.save(cursor_table|nil, records_array) (<=200 items/call)
Provenance: single-page fetches bind _capture_ref/_source_url automatically; multi-page loops auto-bind per checkpoint.save page (or set source_url=res.final_url per item when combining multiple URLs).
Return: return true, {items=records}`

const probeCacheTTL = 10 * time.Minute

type cachedProbeResponse struct {
	resp      acquisition.Response
	expiresAt time.Time
	targetURL string
	profile   string
}

type Prober struct {
	client *fetchgov.SafeClient
	mu     sync.Mutex
	recent map[string]cachedProbeResponse
}

func NewProber(client *fetchgov.SafeClient) *Prober {
	return &Prober{client: client}
}

func probeCacheKey(targetURL, authProfile string) string {
	return strings.TrimSpace(authProfile) + "\x00" + strings.TrimSpace(targetURL)
}

func (p *Prober) rememberRecent(authProfile string, resp acquisition.Response, withRef bool, urls ...string) string {
	if p == nil || resp.Body == "" || resp.Receipt.Status < 200 || resp.Receipt.Status >= 300 {
		return ""
	}
	now := time.Now()
	exp := now.Add(probeCacheTTL)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.recent == nil {
		p.recent = make(map[string]cachedProbeResponse)
	}
	for k, v := range p.recent {
		if now.After(v.expiresAt) {
			delete(p.recent, k)
		}
	}
	for len(p.recent) >= 64 {
		for k := range p.recent {
			delete(p.recent, k)
			break
		}
	}
	for _, u := range urls {
		if strings.TrimSpace(u) == "" {
			continue
		}
		p.recent[probeCacheKey(u, authProfile)] = cachedProbeResponse{resp: resp, expiresAt: exp}
	}
	if withRef {
		ref := "prb_" + contract.RandomToken()
		p.recent[ref] = cachedProbeResponse{resp: resp, expiresAt: exp, targetURL: urls[0], profile: authProfile}
		return ref
	}
	return ""
}

// LookupRecent returns a recently probed 2xx GET response within probeCacheTTL so
// an immediate deploy_and_run trial validates without a duplicate HTTP fetch.
func (p *Prober) LookupRecent(targetURL, authProfile string) (acquisition.Response, bool) {
	if p == nil {
		return acquisition.Response{}, false
	}
	entry, ok := p.lookup(probeCacheKey(targetURL, authProfile))
	return entry.resp, ok
}

// LookupReference returns the probed response for ref if it matches authProfile and
// targetURL (or the probe's final redirected URL).
func (p *Prober) LookupReference(ref, targetURL, authProfile string) (acquisition.Response, bool) {
	resp, _, ok := p.LookupReferenceAny(ref, authProfile, targetURL)
	return resp, ok
}

// LookupReferenceAny resolves a probe_ref against authProfile and optional candidate URLs.
// When candidateURLs are non-empty, at least one must match the probed targetURL or final URL.
// It also returns the probed targetURL (if ref exists for profile) for clear diagnostics.
func (p *Prober) LookupReferenceAny(ref, authProfile string, candidateURLs ...string) (acquisition.Response, string, bool) {
	entry, ok := p.lookup(ref)
	if !ok || entry.profile != authProfile {
		return acquisition.Response{}, "", false
	}
	nonEmpty := 0
	for _, cand := range candidateURLs {
		cand = strings.TrimSpace(cand)
		if cand == "" {
			continue
		}
		nonEmpty++
		if urlsMatchForProbeRef(cand, entry.targetURL) || (entry.resp.Receipt.URL != "" && urlsMatchForProbeRef(cand, entry.resp.Receipt.URL)) {
			return entry.resp, entry.targetURL, true
		}
	}
	if nonEmpty == 0 && entry.targetURL != "" {
		return entry.resp, entry.targetURL, true
	}
	return acquisition.Response{}, entry.targetURL, false
}

// urlsMatchForProbeRef compares two URLs structurally so equivalent parameter
// expansions (e.g. reordered query params, percent-encoded delimiters like ';' vs '%3B',
// or an injected initial pagination param like page=1/offset=0) match cleanly.
func urlsMatchForProbeRef(a, b string) bool {
	if a == b {
		return true
	}
	ua, errA := url.Parse(a)
	ub, errB := url.Parse(b)
	if errA != nil || errB != nil {
		return false
	}
	if !strings.EqualFold(ua.Scheme, ub.Scheme) || !strings.EqualFold(ua.Host, ub.Host) {
		return false
	}
	pa, _ := url.PathUnescape(ua.Path)
	pb, _ := url.PathUnescape(ub.Path)
	if strings.TrimRight(pa, "/") != strings.TrimRight(pb, "/") {
		return false
	}
	qa, qb := ua.Query(), ub.Query()
	stripDefaultPage := func(q url.Values) url.Values {
		out := make(url.Values, len(q))
		for k, vals := range q {
			lk := strings.ToLower(k)
			if (lk == "page" && len(vals) == 1 && (vals[0] == "0" || vals[0] == "1")) ||
				(lk == "offset" && len(vals) == 1 && vals[0] == "0") {
				continue
			}
			out[k] = vals
		}
		return out
	}
	if qa.Encode() == qb.Encode() {
		return true
	}
	return stripDefaultPage(qa).Encode() == stripDefaultPage(qb).Encode()
}

// DraftForReference derives a direct API draft from the exact probe response.
func (p *Prober) DraftForReference(ref, target, profile string) (string, *DraftAPISpec, bool) {
	entry, ok := p.lookup(ref)
	if !ok || entry.targetURL == "" || entry.profile != profile || (target != "" && target != entry.targetURL) {
		return "", nil, false
	}
	summary, err := SummarizeJSON([]byte(entry.resp.Body))
	if err != nil || len(summary.Fields) == 0 {
		return "", nil, false
	}
	return entry.targetURL, buildDraftSpec(entry.targetURL, summary), true
}

func (p *Prober) lookup(key string) (cachedProbeResponse, bool) {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.recent == nil {
		return cachedProbeResponse{}, false
	}
	entry, ok := p.recent[key]
	if !ok {
		return cachedProbeResponse{}, false
	}
	if now.After(entry.expiresAt) {
		delete(p.recent, key)
		return cachedProbeResponse{}, false
	}
	return entry, true
}

// apexWWWFallbackURL checks whether a failed HTTPS request to a bare apex
// domain (eTLD+1) returned a TLS certificate whose SAN list covers www.<host>.
func apexWWWFallbackURL(rawURL string, fetchErr error) (string, bool) {
	var hostErr x509.HostnameError
	if !errors.As(fetchErr, &hostErr) || hostErr.Certificate == nil {
		return "", false
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return "", false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if strings.HasPrefix(host, "www.") {
		return "", false
	}
	etld, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil || host != etld {
		return "", false
	}
	wwwHost := "www." + host
	if hostErr.Certificate.VerifyHostname(wwwHost) != nil {
		return "", false
	}
	if port := u.Port(); port != "" {
		u.Host = wwwHost + ":" + port
	} else {
		u.Host = wwwHost
	}
	return u.String(), true
}

func shouldEscalateProbeToBrowser(err error, req ProbeRequest, client *fetchgov.SafeClient) bool {
	if err == nil || req.UseBrowser == "never" || req.AuthProfile != "" || !client.HasIsolatedBrowser() {
		return false
	}
	return fetchgov.IsPlainHTTPBlockError(err)
}

func (p *Prober) probeViaBrowser(ctx context.Context, req ProbeRequest, res ProbeResult, warning string) (ProbeResult, error) {
	waitMS := 1500
	if req.DetectAPI {
		waitMS = 2500
	}
	renderRes, rerr := p.client.Render(ctx, fetchgov.RenderRequest{URL: req.URL, WaitMS: waitMS})
	if rerr != nil {
		return res, rerr
	}
	res.Status = http.StatusOK
	res.ContentType = "text/html; charset=utf-8"
	res.FinalURL = renderRes.FinalURL
	if res.FinalURL == "" {
		res.FinalURL = req.URL
	}
	if warning != "" {
		res.Warnings = append(res.Warnings, warning)
	}
	if rawJSON, isJSON := UnwrapBrowserJSON(renderRes.HTML); isJSON {
		if sum, jErr := SummarizeJSON([]byte(rawJSON)); jErr == nil {
			res.Kind = "json_api"
			res.ContentType = "application/json"
			res.JSONSummary = sum
			res.RecommendedExecutor = "http_api"
			res.DraftAPISpec = buildDraftSpec(res.FinalURL, sum)
			res.CandidateAPIs = append(res.CandidateAPIs, CandidateAPI{
				Source:         "direct_endpoint",
				Method:         http.MethodGet,
				URL:            res.FinalURL,
				Status:         http.StatusOK,
				ContentType:    "application/json",
				ItemsPath:      sum.ItemsPath,
				ItemCount:      sum.ItemCount,
				TotalFields:    sum.TotalFields,
				PaginationHint: sum.PaginationHint,
				SampleFields:   sum.Fields,
				SampleRow:      sum.SampleRow,
			})
			res.ProbeRef = p.rememberRecent(req.AuthProfile, acquisition.Response{
				Body: rawJSON,
				Receipt: acquisition.Receipt{
					URL: res.FinalURL, RequestedURL: req.URL, Status: http.StatusOK,
					Headers: map[string]string{"content-type": "application/json"},
				},
			}, req.Reference, req.URL, res.FinalURL)
			return res, nil
		}
	}
	gated := false
	if renderRes.HTML != "" {
		if gateReason, isGated := fetchgov.DetectAccessGate(req.URL, res.FinalURL, "text/html", renderRes.HTML); isGated {
			gated = true
			res.Warnings = append(res.Warnings, "access gate detected after browser render: "+gateReason)
		}
		if embedded := ExtractEmbeddedJSON(renderRes.HTML, res.FinalURL); len(embedded) > 0 {
			res.CandidateAPIs = append(res.CandidateAPIs, embedded...)
		}
		selectors, spaShell := ExtractDOMSummary(renderRes.HTML)
		res.DOMSelectors = selectors
		if req.Reference {
			res.SiteLinks = discoverSiteLinks(renderRes.HTML, res.FinalURL, req.LinkQuery)
		}
		if !gated && len(renderRes.NetworkAPIs) == 0 {
			if spaShell {
				res.Kind = "html_spa_candidate"
			} else {
				res.Kind = "html_static"
			}
			res.RecommendedExecutor = "lua_sandbox"
			res.LuaSandboxContract = CompactLuaContract
		}
	}
	for _, capAPI := range renderRes.NetworkAPIs {
		res.NetworkCaptures = append(res.NetworkCaptures, capAPI)
		itemsPath, itemCount := parseCapturedArrayHint(capAPI.ResponseSchema)
		res.CandidateAPIs = append(res.CandidateAPIs, CandidateAPI{
			Source:         "xhr_network",
			Method:         capAPI.Method,
			URL:            capAPI.URL,
			Status:         capAPI.Status,
			ContentType:    capAPI.ContentType,
			ItemsPath:      itemsPath,
			ItemCount:      itemCount,
			RequestHeaders: capAPI.RequestHeaders,
			RequestBody:    capAPI.RequestBody,
			SampleFields:   capAPI.ResponseSchema,
			SampleRow:      capAPI.SampleRow,
		})
	}
	if gated && len(res.NetworkCaptures) == 0 {
		res.Kind = "blocked"
		return res, nil
	}
	if len(res.NetworkCaptures) > 0 {
		res.Kind = "json_api"
		res.RecommendedExecutor = "http_api"
		bestCap := selectBestNetworkCapture(res.NetworkCaptures)
		itemsPath, _ := parseCapturedArrayHint(bestCap.ResponseSchema)
		res.DraftAPISpec = &DraftAPISpec{
			URLTemplate:  bestCap.URL,
			Method:       bestCap.Method,
			Headers:      bestCap.RequestHeaders,
			BodyTemplate: bestCap.RequestBody,
			ItemsPath:    itemsPath,
			Pagination:   "none",
		}
	} else if res.Kind == "" {
		res.Kind = "html_static"
		res.RecommendedExecutor = "lua_sandbox"
		res.LuaSandboxContract = CompactLuaContract
	}
	return res, nil
}

func (p *Prober) Probe(ctx context.Context, req ProbeRequest) (ProbeResult, error) {
	if req.UseBrowser == "" {
		req.UseBrowser = "auto"
	}
	req.AuthProfile = fetchgov.CanonicalAuthProfileID(req.AuthProfile)
	target, err := p.client.ScopedTarget(req.URL, req.AuthProfile)
	if err != nil {
		return ProbeResult{Kind: "blocked"}, err
	}
	req.URL = target
	res := ProbeResult{
		URL:           req.URL,
		RobotsAllowed: true,
	}

	// When the caller explicitly requests use_browser="always", go straight to the
	// isolated browser without hitting the plain-HTTP circuit breaker first.
	if req.UseBrowser == "always" && req.AuthProfile == "" && p.client.HasIsolatedBrowser() {
		browserRes, berr := p.probeViaBrowser(ctx, req, res, "")
		if berr != nil {
			var ge *fetchgov.GovernanceError
			if errors.As(berr, &ge) && ge.Code == fetchgov.ErrCodeRobotsDisallowed {
				browserRes.RobotsAllowed = false
				browserRes.Kind = "blocked"
			}
			return browserRes, berr
		}
		return browserRes, nil
	}

	resp, err := p.client.Fetch(ctx, fetchgov.FetchRequest{
		URL:         req.URL,
		Method:      http.MethodGet,
		AuthProfile: req.AuthProfile,
		Stateless:   req.Reference,
	})
	if err != nil {
		if wwwTarget, ok := apexWWWFallbackURL(req.URL, err); ok {
			if scopedWWW, scopeErr := p.client.ScopedTarget(wwwTarget, req.AuthProfile); scopeErr == nil {
				retryResp, retryErr := p.client.Fetch(ctx, fetchgov.FetchRequest{
					URL:         scopedWWW,
					Method:      http.MethodGet,
					AuthProfile: req.AuthProfile,
					Stateless:   req.Reference,
				})
				if retryErr == nil {
					resp = retryResp
					err = nil
					req.URL = scopedWWW
					res.URL = scopedWWW
					res.Warnings = append(res.Warnings, "apex host TLS certificate covers www subdomain; automatically resolved to "+scopedWWW)
				}
			}
		}
	}
	if err != nil {
		if shouldEscalateProbeToBrowser(err, req, p.client) {
			if browserRes, rerr := p.probeViaBrowser(ctx, req, res, "plain HTTP request was blocked; automatically rendered via isolated browser"); rerr == nil {
				return browserRes, nil
			}
		}
		var ge *fetchgov.GovernanceError
		if errors.As(err, &ge) && ge.Code == fetchgov.ErrCodeRobotsDisallowed {
			res.RobotsAllowed = false
			res.Kind = "blocked"
			return res, err
		}
		if errors.As(err, &ge) {
			res.Kind = "blocked"
			res.Status = ge.StatusCode
		}
		return res, err
	}

	res.FinalURL = resp.Receipt.URL
	if res.FinalURL == "" {
		res.FinalURL = req.URL
	}
	res.ProbeRef = p.rememberRecent(req.AuthProfile, resp, req.Reference, req.URL, res.FinalURL)
	res.Status = resp.Receipt.Status
	res.ContentType = resp.Receipt.Headers["content-type"]

	lowerCT := strings.ToLower(res.ContentType)
	trimmed := strings.TrimSpace(resp.Body)
	if strings.Contains(lowerCT, "json") || strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		if sum, jerr := SummarizeJSON([]byte(trimmed)); jerr == nil {
			res.Kind = "json_api"
			res.JSONSummary = sum
			res.RecommendedExecutor = "http_api"
			res.CandidateAPIs = []CandidateAPI{{
				Source:         "direct_endpoint",
				Method:         http.MethodGet,
				URL:            res.FinalURL,
				Status:         res.Status,
				ContentType:    res.ContentType,
				ItemsPath:      sum.ItemsPath,
				ItemCount:      sum.ItemCount,
				TotalFields:    sum.TotalFields,
				PaginationHint: sum.PaginationHint,
				SampleFields:   sum.Fields,
				SampleRow:      sum.SampleRow,
			}}
			res.DraftAPISpec = buildDraftSpec(res.FinalURL, sum)
			return res, nil
		}
	}

	if strings.Contains(lowerCT, "rss+xml") || strings.Contains(lowerCT, "atom+xml") || strings.Contains(trimmed, "<rss") || strings.Contains(trimmed, "<feed") {
		res.Kind = "feed"
		res.RecommendedExecutor = "lua_sandbox"
		res.LuaSandboxContract = CompactLuaContract
		return res, nil
	}

	gateReason, gated := fetchgov.DetectAccessGate(req.URL, res.FinalURL, res.ContentType, resp.Body)
	if gated {
		res.Warnings = append(res.Warnings, "access gate detected: "+gateReason)
	}

	embedded := ExtractEmbeddedJSON(resp.Body, res.FinalURL)
	hasEmbeddedRows := false
	for _, emb := range embedded {
		if emb.ItemCount > 0 {
			hasEmbeddedRows = true
			break
		}
	}
	if len(embedded) > 0 {
		res.CandidateAPIs = append(res.CandidateAPIs, embedded...)
	}
	selectors, spaShell := ExtractDOMSummary(resp.Body)
	res.DOMSelectors = selectors
	if req.Reference {
		res.SiteLinks = discoverSiteLinks(resp.Body, res.FinalURL, req.LinkQuery)
	}

	// Trigger headless browser structurally when:
	// - explicitly requested (use_browser="always"), OR
	// - in auto mode without an access gate when the static HTML is an SPA shell
	//   OR when the caller requested API discovery on a hydrated app bundle that
	//   returned zero embedded data rows (e.g. client-side filtered/paginated views).
	shouldBrowser := req.UseBrowser == "always" ||
		(req.UseBrowser == "auto" && !gated && (spaShell || (req.DetectAPI && !hasEmbeddedRows && HasAppScriptBundles(resp.Body))))
	if shouldBrowser && req.AuthProfile == "" {
		waitMS := 1500
		if req.DetectAPI {
			waitMS = 2500
		}
		renderRes, rerr := p.client.Render(ctx, fetchgov.RenderRequest{URL: res.FinalURL, WaitMS: waitMS})
		if rerr == nil {
			if renderRes.FinalURL != "" {
				res.FinalURL = renderRes.FinalURL
			}
			if renderRes.HTML != "" {
				renderedGateReason, renderedGated := fetchgov.DetectAccessGate(req.URL, res.FinalURL, "text/html", renderRes.HTML)
				if renderedGated {
					gated = true
					res.Warnings = append(res.Warnings, "access gate detected after browser render: "+renderedGateReason)
				} else {
					gated = false
				}
				renderedSelectors, renderedSPA := ExtractDOMSummary(renderRes.HTML)
				if len(renderedSelectors) > 0 {
					res.DOMSelectors = renderedSelectors
				}
				spaShell = renderedSPA
				if req.Reference {
					if links := discoverSiteLinks(renderRes.HTML, res.FinalURL, req.LinkQuery); len(links) > 0 {
						res.SiteLinks = links
					}
				}
			}
			for _, capAPI := range renderRes.NetworkAPIs {
				res.NetworkCaptures = append(res.NetworkCaptures, capAPI)
				itemsPath, itemCount := parseCapturedArrayHint(capAPI.ResponseSchema)
				res.CandidateAPIs = append(res.CandidateAPIs, CandidateAPI{
					Source:         "xhr_network",
					Method:         capAPI.Method,
					URL:            capAPI.URL,
					Status:         capAPI.Status,
					ContentType:    capAPI.ContentType,
					ItemsPath:      itemsPath,
					ItemCount:      itemCount,
					RequestHeaders: capAPI.RequestHeaders,
					RequestBody:    capAPI.RequestBody,
					SampleFields:   capAPI.ResponseSchema,
					SampleRow:      capAPI.SampleRow,
				})
			}
		} else {
			res.Warnings = append(res.Warnings, "dynamic browser rendering unavailable or failed: "+rerr.Error())
		}
	} else if spaShell && req.UseBrowser == "never" {
		res.Warnings = append(res.Warnings, "SPA shell detected; enable browser-sidecar with use_browser=auto/always to render dynamic content")
	}

	if gated && len(res.NetworkCaptures) == 0 {
		res.Kind = "blocked"
		return res, nil
	}
	if len(res.NetworkCaptures) > 0 {
		res.Kind = "json_api"
		res.RecommendedExecutor = "http_api"
		bestCap := selectBestNetworkCapture(res.NetworkCaptures)
		itemsPath, _ := parseCapturedArrayHint(bestCap.ResponseSchema)
		res.DraftAPISpec = &DraftAPISpec{
			URLTemplate:  bestCap.URL,
			Method:       bestCap.Method,
			Headers:      bestCap.RequestHeaders,
			BodyTemplate: bestCap.RequestBody,
			ItemsPath:    itemsPath,
		}
	} else if spaShell {
		res.Kind = "html_spa_candidate"
		res.RecommendedExecutor = "lua_sandbox"
		res.LuaSandboxContract = CompactLuaContract
	} else {
		res.Kind = "html_static"
		res.RecommendedExecutor = "lua_sandbox"
		res.LuaSandboxContract = CompactLuaContract
	}
	return res, nil
}

func parseCapturedArrayHint(schema map[string]string) (string, int) {
	bestPath := ""
	bestCount := 0
	for k, v := range schema {
		if strings.HasPrefix(v, "array(") && strings.HasSuffix(v, ")") && !strings.Contains(k, "[]") {
			n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(v, "array("), ")"))
			if err == nil && (bestPath == "" || n > bestCount) {
				bestPath = k
				bestCount = n
			}
		}
	}
	return bestPath, bestCount
}

func selectBestNetworkCapture(captures []acquisition.NetworkAPICapture) acquisition.NetworkAPICapture {
	score := func(c acquisition.NetworkAPICapture) int {
		path, count := parseCapturedArrayHint(c.ResponseSchema)
		if count == 0 {
			if strings.EqualFold(c.Method, http.MethodPost) {
				return 5
			}
			return 0
		}
		rowPrefix := path + "[]."
		fieldCount := 0
		for k := range c.ResponseSchema {
			if strings.HasPrefix(k, rowPrefix) {
				fieldCount++
			}
		}
		if fieldCount < 1 {
			fieldCount = 1
		}
		cappedCount := minInt(count, 30)
		s := cappedCount * minInt(fieldCount, 40)
		if strings.EqualFold(c.Method, http.MethodPost) {
			s += 50
		}
		return s
	}
	best := captures[0]
	bestScore := score(best)
	for _, c := range captures[1:] {
		if sc := score(c); sc > bestScore {
			best = c
			bestScore = sc
		}
	}
	return best
}

// NormalizeAPIPagination maps human-readable pagination hints (e.g. "meta.next_page",
// "pagination.next_cursor", "offset") to the strict APISpec.Pagination enum:
// "none", "page", "offset", or "cursor".
func NormalizeAPIPagination(hint string) string {
	lower := strings.ToLower(strings.TrimSpace(hint))
	if lower == "" || lower == "none" {
		return "none"
	}
	switch lower {
	case "page", "offset", "cursor":
		return lower
	}
	switch {
	case strings.Contains(lower, "offset"):
		return "offset"
	case strings.Contains(lower, "page"):
		return "page"
	case strings.Contains(lower, "cursor"), strings.Contains(lower, "next"), strings.Contains(lower, "has_more"):
		return "cursor"
	default:
		return "none"
	}
}

func buildDraftSpec(endpoint string, sum *JSONSummary) *DraftAPISpec {
	if sum == nil {
		return nil
	}
	mapping := make(map[string]string, len(sum.Fields))
	for field, kind := range sum.Fields {
		if strings.HasPrefix(field, "/") || kind == "object" || kind == "array" {
			continue
		}
		mapping[field] = "/" + escapePointer(field)
	}
	return &DraftAPISpec{
		URLTemplate:  endpoint,
		Method:       http.MethodGet,
		ItemsPath:    sum.ItemsPath,
		FieldMapping: mapping,
		Pagination:   NormalizeAPIPagination(sum.PaginationHint),
	}
}
