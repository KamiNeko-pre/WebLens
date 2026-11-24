package fetchgov

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gorelay/internal/acquisition"
)

type stubRequester struct {
	fn func(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error)
}

func (s *stubRequester) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	return s.fn(ctx, opts)
}
func (s *stubRequester) Close() {}

type stubRenderer struct {
	res RenderResult
	err error
}

func (r *stubRenderer) RenderAndSniff(context.Context, RenderRequest) (RenderResult, error) {
	return r.res, r.err
}

func TestSafeClientBlocksSSRFAndNonPublicURLs(t *testing.T) {
	client, err := NewSafeClient(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	for _, target := range []string{
		"http://127.0.0.1:8080/admin",
		"http://localhost/metrics",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.5/secret",
		"file:///etc/passwd",
	} {
		_, err := client.Fetch(context.Background(), FetchRequest{URL: target})
		var ge *GovernanceError
		if !errors.As(err, &ge) || ge.Code != ErrCodeSSRFBlocked {
			t.Fatalf("url %q error = %v, want SSRF_BLOCKED", target, err)
		}
	}
}

func TestSafeClientEnforcesRobotsAndCircuitBreaker(t *testing.T) {
	var hits atomic.Int32
	cfg := DefaultConfig()
	cfg.RequestsPerSec = 100
	cfg.Burst = 100
	cfg.CircuitCooldown = 10 * time.Second
	cfg.RequesterFactory = func(acquisition.Policy) (Requester, error) {
		return &stubRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			if strings.HasSuffix(opts.URL, "/robots.txt") {
				return acquisition.Response{
					Body:    "User-agent: *\nDisallow: /private/\nAllow: /private/public-docs\n",
					Receipt: acquisition.Receipt{Status: 200, Headers: map[string]string{"content-type": "text/plain"}},
				}, nil
			}
			hits.Add(1)
			if strings.Contains(opts.URL, "/limit") {
				return acquisition.Response{
					Body: "too many requests",
					Receipt: acquisition.Receipt{
						Status:  429,
						Headers: map[string]string{"retry-after": "30", "content-type": "text/plain"},
					},
				}, nil
			}
			return acquisition.Response{
				Body:    `{"ok":true}`,
				Receipt: acquisition.Receipt{Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		}}, nil
	}

	client, err := NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/private/secret"}); err == nil {
		t.Fatal("disallowed robots path succeeded")
	} else if ge := err.(*GovernanceError); ge.Code != ErrCodeRobotsDisallowed {
		t.Fatalf("robots error = %v", ge)
	}

	resp, err := client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/private/public-docs"})
	if err != nil || resp.Body != `{"ok":true}` {
		t.Fatalf("allowed Allow-override path failed: resp=%+v err=%v", resp, err)
	}

	_, err = client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/limit"})
	if ge := err.(*GovernanceError); ge == nil || ge.Code != ErrCodeRateLimited || ge.RetryAfterSec != 30 {
		t.Fatalf("expected RATE_LIMITED with retry-after=30, got %v", err)
	}

	before := hits.Load()
	_, err = client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/private/public-docs"})
	if ge := err.(*GovernanceError); ge == nil || ge.Code != ErrCodeCircuitOpen {
		t.Fatalf("expected CIRCUIT_OPEN after 429, got %v", err)
	}
	if hits.Load() != before {
		t.Fatal("circuit open still hit upstream requester")
	}
}

func TestSafeClientRejectsBinaryContentOversizedAuthMismatchAndChallenge(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RespectRobots = false
	cfg.MaxBodyBytes = 64
	cfg.RequestsPerSec = 100
	cfg.Burst = 100
	cfg.AuthProfiles = map[string]AuthProfile{
		"gh": {Name: "gh", AllowedDomains: []string{"api.github.com"}, HeaderName: "Authorization", HeaderPrefix: "Bearer ", Secret: "secret-tok"},
	}
	cfg.Renderer = &stubRenderer{res: RenderResult{BlockedReason: "cloudflare turnstile"}}
	cfg.RequesterFactory = func(acquisition.Policy) (Requester, error) {
		return &stubRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			switch {
			case strings.Contains(opts.URL, "/zip"):
				return acquisition.Response{Body: "PK...", Receipt: acquisition.Receipt{Status: 200, Headers: map[string]string{"content-type": "application/zip"}}}, nil
			case strings.Contains(opts.URL, "/big"):
				return acquisition.Response{Body: strings.Repeat("a", 128), Receipt: acquisition.Receipt{Status: 200, Headers: map[string]string{"content-type": "text/plain"}}}, nil
			case strings.Contains(opts.URL, "/cf"):
				return acquisition.Response{Body: "<html>Attention Required! | Cloudflare</html>", Receipt: acquisition.Receipt{Status: 403, Headers: map[string]string{"content-type": "text/html"}}}, nil
			default:
				if opts.Headers["Authorization"] != "Bearer secret-tok" {
					return acquisition.Response{Receipt: acquisition.Receipt{Status: http.StatusUnauthorized}}, nil
				}
				return acquisition.Response{Body: `{"ok":true}`, Receipt: acquisition.Receipt{Status: 200, Headers: map[string]string{"content-type": "application/json"}}}, nil
			}
		}}, nil
	}

	client, err := NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/zip"}); err.(*GovernanceError).Code != ErrCodeContentTypeRejected {
		t.Fatalf("zip unexpected err: %v", err)
	}
	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/big"}); err.(*GovernanceError).Code != ErrCodeBodyTooLarge {
		t.Fatalf("oversized unexpected err: %v", err)
	}
	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://evil.org/api", AuthProfile: "gh"}); err.(*GovernanceError).Code != ErrCodeAuthRequired {
		t.Fatalf("foreign domain received auth profile")
	}
	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://api.github.com/repos", AuthProfile: "gh"}); err != nil {
		t.Fatalf("authorized domain failed: %v", err)
	}
	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://example.org/cf"}); err.(*GovernanceError).Code != ErrCodeChallengeBlocked {
		t.Fatalf("expected challenge block, got %v", err)
	}
	if _, err := client.Render(context.Background(), RenderRequest{URL: "https://spa.example.com"}); err.(*GovernanceError).Code != ErrCodeChallengeBlocked {
		t.Fatalf("expected renderer challenge block, got %v", err)
	}
}

func TestLoadAuthProfilesFromJSONAndPerRequestAllowedDomains(t *testing.T) {
	arrProfiles, err := LoadAuthProfilesFromJSON(`[{"name":"gh","allowed_domains":["api.github.com"],"header_name":"Authorization","header_prefix":"Bearer ","env_var":"GH_TOKEN"}]`)
	if err != nil || arrProfiles["gh"].HeaderName != "Authorization" {
		t.Fatalf("array parse failed: %+v err=%v", arrProfiles, err)
	}
	mapProfiles, err := LoadAuthProfilesFromJSON(`{"gh":{"allowed_domains":["api.github.com"],"header_name":"X-Api-Key","env_var":"GH_TOKEN"}}`)
	if err != nil || mapProfiles["gh"].Name != "gh" || mapProfiles["gh"].HeaderName != "X-Api-Key" {
		t.Fatalf("object parse failed: %+v err=%v", mapProfiles, err)
	}

	cfg := DefaultConfig()
	cfg.RespectRobots = false
	cfg.RequestsPerSec = 100
	cfg.Burst = 100
	cfg.RequesterFactory = func(acquisition.Policy) (Requester, error) {
		return &stubRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			return acquisition.Response{Body: `{"ok":true}`, Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}}}, nil
		}}, nil
	}
	client, err := NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://other.example.com/a", AllowedDomains: []string{"allowed.example.com"}}); err == nil || err.(*GovernanceError).Code != ErrCodeSSRFBlocked {
		t.Fatalf("expected SSRF_BLOCKED for host outside allowed_domains, got %v", err)
	}
	if _, err := client.Fetch(context.Background(), FetchRequest{URL: "https://sub.allowed.example.com/a", AllowedDomains: []string{"allowed.example.com"}}); err != nil {
		t.Fatalf("expected subdomain within allowed_domains to succeed, got %v", err)
	}
}

func TestConfigFromEnvReplayPreservesSSRFAndAuthProfile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target := r.URL.Query().Get("url")
		if strings.HasSuffix(target, "/robots.txt") {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("User-agent: *\nDisallow: /private/\n"))
			return
		}
		if r.Header.Get("Authorization") != "Bearer tok-eval-99" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"url":"` + target + `"}`))
	}))
	defer srv.Close()

	t.Setenv("GORELAY_ALLOW_REPLAY", "1")
	t.Setenv("GORELAY_REPLAY_UPSTREAM", srv.URL)
	t.Setenv("GORELAY_REPLAY_DOMAINS", "ats.replay.example")
	t.Setenv("EVAL_ATS_SECRET", "tok-eval-99")
	t.Setenv("GORELAY_AUTH_PROFILES_JSON", `[{"name":"ats","allowed_domains":["ats.replay.example"],"header_name":"Authorization","header_prefix":"Bearer ","env_var":"EVAL_ATS_SECRET"}]`)
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	resp, err := client.Fetch(context.Background(), FetchRequest{URL: "https://ats.replay.example/jobs?page=2", AuthProfile: "ats"})
	if err != nil || !strings.Contains(resp.Body, `page=2`) {
		t.Fatalf("expected replay fetch with AuthProfile to succeed, got resp=%+v err=%v", resp, err)
	}
	// SSRF targets must STILL hit real PublicFetcher and fail cleanly.
	for _, blocked := range []string{"http://127.0.0.1:8080/healthz", "http://169.254.169.254/latest/meta-data/", "http://10.0.0.1/"} {
		_, bErr := client.Fetch(context.Background(), FetchRequest{URL: blocked})
		var ge *GovernanceError
		if !errors.As(bErr, &ge) || ge.Code != ErrCodeSSRFBlocked {
			t.Fatalf("expected SSRF_BLOCKED for %s with replay enabled, got %v", blocked, bErr)
		}
	}
}

func TestConfigFromEnvRejectsUnsafeReplayUpstream(t *testing.T) {
	t.Setenv("GORELAY_REPLAY_UPSTREAM", "http://127.0.0.1:18088")
	t.Setenv("GORELAY_REPLAY_DOMAINS", "ats.replay.example")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("expected error when GORELAY_ALLOW_REPLAY is unset")
	}
	t.Setenv("GORELAY_ALLOW_REPLAY", "1")
	t.Setenv("GORELAY_REPLAY_UPSTREAM", "https://attacker.example.org")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("expected error when GORELAY_REPLAY_UPSTREAM targets non-loopback host")
	}
}
