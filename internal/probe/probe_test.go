package probe

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/fetchgov"
)

type probeRequesterStub struct {
	body        string
	contentType string
}

func (s *probeRequesterStub) FetchRequest(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	if strings.HasSuffix(opts.URL, "/robots.txt") {
		return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
	}
	return acquisition.Response{
		Body: s.body,
		Receipt: acquisition.Receipt{
			URL:     opts.URL,
			Status:  200,
			Headers: map[string]string{"content-type": s.contentType},
		},
	}, nil
}
func (s *probeRequesterStub) Close() {}

type probeRendererStub struct {
	res fetchgov.RenderResult
}

func (r *probeRendererStub) RenderAndSniff(context.Context, fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
	return r.res, nil
}

func TestProberDetectsDirectJSONAPIAndPagination(t *testing.T) {
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec = 100
	cfg.Burst = 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &probeRequesterStub{
			contentType: "application/json",
			body: `{
				"next_cursor": "cur_2",
				"data": {
					"releases": [
						{"id": "v1.26.0", "name": "Go 1.26.0", "prerelease": false, "downloads": 42}
					]
				}
			}`,
		}, nil
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	out, err := NewProber(client).Probe(context.Background(), ProbeRequest{URL: "https://api.example.com/releases", DetectAPI: true})
	if err != nil {
		t.Fatal(err)
	}
	if out.Kind != "json_api" || out.RecommendedExecutor != "http_api" || out.JSONSummary == nil {
		t.Fatalf("unexpected probe outcome: %+v", out)
	}
	if out.JSONSummary.ItemsPath != "/data/releases" || out.JSONSummary.PaginationHint != "next_cursor" {
		t.Fatalf("unexpected items path or pagination: %+v", out.JSONSummary)
	}
	if out.DraftAPISpec == nil || out.DraftAPISpec.ItemsPath != "/data/releases" {
		t.Fatalf("missing draft API spec: %+v", out.DraftAPISpec)
	}
}

func TestProberDetectsEmbeddedAndXHRCandidatesOnSPA(t *testing.T) {
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec = 100
	cfg.Burst = 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &probeRequesterStub{
			contentType: "text/html",
			body:        `<html><body><div id="root"></div><noscript>Enable JavaScript</noscript></body></html>`,
		}, nil
	}
	cfg.Renderer = &probeRendererStub{
		res: fetchgov.RenderResult{
			FinalURL: "https://app.example.com",
			HTML:     `<html><body><article><h3>Item 1</h3><a href="/1">read</a></article><article><h3>Item 2</h3><a href="/2">read</a></article></body></html>`,
			NetworkAPIs: []acquisition.NetworkAPICapture{{
				Method:         "GET",
				URL:            "https://app.example.com/api/v1/feed?page=1",
				Status:         200,
				ContentType:    "application/json",
				ResponseSchema: map[string]string{"title": "string", "id": "string"},
			}},
		},
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	out, err := NewProber(client).Probe(context.Background(), ProbeRequest{URL: "https://app.example.com", DetectAPI: true, UseBrowser: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if out.RecommendedExecutor != "http_api" || len(out.NetworkCaptures) != 1 || out.DraftAPISpec.URLTemplate != "https://app.example.com/api/v1/feed?page=1" {
		t.Fatalf("expected XHR API sniff upgrade to http_api: %+v", out)
	}
	if len(out.DOMSelectors) == 0 {
		t.Fatal("expected rendered DOM selectors summary")
	}
	if len(out.LuaSandboxContract) > 1200 {
		t.Fatalf("lua contract unexpectedly bloated: %d chars", len(out.LuaSandboxContract))
	}

	// Verify 60s short-lived probe response cache hits with exact URL/finalURL.
	cached, ok := NewProber(client).LookupRecent("https://app.example.com", "")
	if ok || cached.Body != "" {
		t.Fatal("fresh prober must start with empty cache")
	}
	p2 := NewProber(client)
	if _, err := p2.Probe(context.Background(), ProbeRequest{URL: "https://app.example.com", UseBrowser: "never"}); err != nil {
		t.Fatal(err)
	}
	if got, ok := p2.LookupRecent("https://app.example.com", ""); !ok || !strings.Contains(got.Body, "root") {
		t.Fatalf("expected LookupRecent cache hit after Probe, got ok=%v body=%q", ok, got.Body)
	}
}

func TestProberDetectsSSRInitialStateJSON(t *testing.T) {
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec = 100
	cfg.Burst = 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &probeRequesterStub{
			contentType: "text/html; charset=utf-8",
			body: `<html><head><title>Vertical Jobs</title></head><body><div id="app"></div>
<script>window.__INITIAL_STATE__={"jobStore":{"items":[{"jobId":101,"title":"Go Backend Intern","city":"Beijing","salary":"25k"},{"jobId":102,"title":"AI Infra Intern","city":"Shanghai","salary":"28k"}],"total":40,"page":1}};(function(){})();</script>
</body></html>`,
		}, nil
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	out, err := NewProber(client).Probe(context.Background(), ProbeRequest{URL: "https://jobs.example.com/search", DetectAPI: true, UseBrowser: "never"})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.CandidateAPIs) == 0 || out.CandidateAPIs[0].Source != "embedded_json:window.__INITIAL_STATE__" {
		t.Fatalf("expected window.__INITIAL_STATE__ embedded JSON candidate, got %+v", out.CandidateAPIs)
	}
	cand := out.CandidateAPIs[0]
	if cand.ItemsPath != "/jobStore/items" || cand.SampleFields["jobId"] == "" || cand.SampleFields["salary"] != "string" {
		t.Fatalf("unexpected SSR state candidate summary: %+v", cand)
	}
}

type probeFuncRequester struct {
	fn func(context.Context, acquisition.RequestOptions) (acquisition.Response, error)
}

func (f probeFuncRequester) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	if strings.HasSuffix(opts.URL, "/robots.txt") {
		return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
	}
	return f.fn(ctx, opts)
}
func (f probeFuncRequester) Close() {}

func makeSelfSignedCert(t *testing.T, dnsNames []string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsNames[0]},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func TestProberApexWWWFallbackFromCertSAN(t *testing.T) {
	cert := makeSelfSignedCert(t, []string{"www.apex.example"})
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return probeFuncRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			if opts.URL == "https://apex.example" || opts.URL == "https://apex.example/" {
				return acquisition.Response{}, x509.HostnameError{Certificate: cert, Host: "apex.example"}
			}
			if strings.HasPrefix(opts.URL, "https://www.apex.example") {
				return acquisition.Response{
					Body:    `<html><body><main><a href="/catalog/items">Catalog</a></main></body></html>`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "text/html"}},
				}, nil
			}
			return acquisition.Response{}, fmt.Errorf("unexpected url %s", opts.URL)
		}}, nil
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	out, err := NewProber(client).Probe(context.Background(), ProbeRequest{URL: "https://apex.example", Reference: true, UseBrowser: "never"})
	if err != nil {
		t.Fatalf("expected apex www fallback to succeed, got %v", err)
	}
	if !strings.HasPrefix(out.FinalURL, "https://www.apex.example") || len(out.Warnings) == 0 {
		t.Fatalf("expected www fallback final URL and warning, got %+v", out)
	}
}

func TestProberStructuralGateDetectionOnCallbackRedirect(t *testing.T) {
	var renderCalled bool
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return probeFuncRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			return acquisition.Response{
				Body: `<html><head><script>window.__check=1;</script></head><body><div id="gate"></div></body></html>`,
				Receipt: acquisition.Receipt{
					RequestedURL: opts.URL,
					URL:          "https://portal.example.com/auth/verify?callbackUrl=%2Fitems%3Fq%3Dgo",
					Status:       200,
					Headers:      map[string]string{"content-type": "text/html"},
				},
			}, nil
		}}, nil
	}
	cfg.Renderer = &probeRendererFuncStub{fn: func(context.Context, fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
		renderCalled = true
		return fetchgov.RenderResult{}, nil
	}}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	out, err := NewProber(client).Probe(context.Background(), ProbeRequest{URL: "https://portal.example.com/items?q=go", DetectAPI: true, UseBrowser: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Kind != "blocked" || len(out.Warnings) == 0 || !strings.Contains(out.Warnings[0], "access gate") {
		t.Fatalf("expected structural callback redirect gate to be classified blocked, got %+v", out)
	}
	if renderCalled {
		t.Fatal("auto mode must not invoke browser renderer on a detected access gate")
	}
}

type probeRendererFuncStub struct {
	fn func(context.Context, fetchgov.RenderRequest) (fetchgov.RenderResult, error)
}

func (r *probeRendererFuncStub) RenderAndSniff(ctx context.Context, req fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
	return r.fn(ctx, req)
}

func TestProberWideObjectInventoryAndStructuralLinkRanking(t *testing.T) {
	// 55-field object where first 30 alphabetical keys are null/empty/image URLs and
	// informative scalar keys sit at the tail (z_01..z_25).
	var pairs []string
	for i := 1; i <= 15; i++ {
		pairs = append(pairs, fmt.Sprintf(`"a_%02d_null": null`, i))
	}
	for i := 1; i <= 15; i++ {
		pairs = append(pairs, fmt.Sprintf(`"b_%02d_logo": "https://cdn.example.com/img_%02d.png"`, i, i))
	}
	for i := 1; i <= 25; i++ {
		pairs = append(pairs, fmt.Sprintf(`"z_%02d_val": "record_%02d"`, i, i))
	}
	raw := `{"items":[{` + strings.Join(pairs, ",") + `}]}`
	sum, err := SummarizeJSON([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if sum.TotalFields != 55 || len(sum.Fields) != 55 {
		t.Fatalf("expected all 55 fields inventoried, got total=%d len=%d", sum.TotalFields, len(sum.Fields))
	}
	if sum.SampleRow["z_01_val"] != "record_01" || sum.SampleRow["z_20_val"] != "record_20" {
		t.Fatalf("expected informative tail scalars preserved in sample_row, got %+v", sum.SampleRow)
	}

	// 16 navbar links followed by 3 main content links: content links must rank first.
	var navLinks strings.Builder
	for i := 1; i <= 16; i++ {
		fmt.Fprintf(&navLinks, `<a href="/nav-%d">Nav %d</a>`, i, i)
	}
	html := `<html><body><header><nav>` + navLinks.String() + `</nav></header><main><article><a href="/section/detail/101">Primary Item A</a><a href="/section/detail/102">Primary Item B</a></article></main></body></html>`
	links := discoverSiteLinks(html, "https://site.example.com/", "")
	if len(links) < 18 {
		t.Fatalf("expected >12 links discovered without early header cutoff, got %d", len(links))
	}
	if !strings.Contains(links[0].URL, "/section/detail/101") || !strings.Contains(links[1].URL, "/section/detail/102") {
		t.Fatalf("expected main content links ranked ahead of header nav chrome, got top=%+v", links[:4])
	}
}

func TestProberDetectAPITriggersBrowserOnEmptyHydratedShell(t *testing.T) {
	// >300 chars of chrome prose (so visibleText >= 200), external JS bundle,
	// and empty hydration list (ItemCount == 0).
	navText := strings.Repeat("Navigation filter category option label ", 12)
	body := `<html><body><header>` + navText + `</header><div id="app"></div><script src="/static/bundle.js"></script><script>window.__INITIAL_STATE__={"store":{"items":[]}};</script></body></html>`

	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &probeRequesterStub{contentType: "text/html; charset=utf-8", body: body}, nil
	}
	cfg.Renderer = &probeRendererStub{
		res: fetchgov.RenderResult{
			FinalURL: "https://app.example.com/list?q=test",
			HTML:     `<html><body><main><article><a href="/detail/99">Result 99</a></article></main></body></html>`,
			NetworkAPIs: []acquisition.NetworkAPICapture{
				{
					Method:         "GET",
					URL:            "https://app.example.com/api/ping",
					Status:         200,
					ContentType:    "application/json",
					ResponseSchema: map[string]string{"/ok": "boolean"},
				},
				{
					Method:         "POST",
					URL:            "https://app.example.com/api/search",
					Status:         200,
					ContentType:    "application/json",
					RequestHeaders: map[string]string{"content-type": "application/json"},
					RequestBody:    `{"q":"test","page":1}`,
					ResponseSchema: map[string]string{"/data/records": "array(12)", "/data/records[].id": "integer"},
				},
			},
		},
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	out, err := NewProber(client).Probe(context.Background(), ProbeRequest{URL: "https://app.example.com/list?q=test", DetectAPI: true, UseBrowser: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if out.RecommendedExecutor != "http_api" || out.DraftAPISpec == nil {
		t.Fatalf("expected hydrated empty-list page to trigger browser XHR sniffing, got %+v", out)
	}
	if out.DraftAPISpec.URLTemplate != "https://app.example.com/api/search" || out.DraftAPISpec.Method != "POST" ||
		out.DraftAPISpec.BodyTemplate != `{"q":"test","page":1}` || out.DraftAPISpec.ItemsPath != "/data/records" {
		t.Fatalf("expected richest array XHR POST spec selected, got %+v", out.DraftAPISpec)
	}
}

func TestSelectBestNetworkCapturePrefersWideDataTableOverNarrowLookupList(t *testing.T) {
	narrowLookup := acquisition.NetworkAPICapture{
		Method: "GET",
		URL:    "https://app.example.com/api/codes",
		ResponseSchema: map[string]string{
			"/data":        "array(220)",
			"/data[].code": "string",
			"/data[].name": "string",
		},
	}
	wideTable := acquisition.NetworkAPICapture{
		Method:      "POST",
		URL:         "https://app.example.com/api/list",
		RequestBody: `{"page":1}`,
		ResponseSchema: map[string]string{
			"/data/rows":          "array(20)",
			"/data/rows[].id":     "integer",
			"/data/rows[].title":  "string",
			"/data/rows[].owner":  "string",
			"/data/rows[].region": "string",
			"/data/rows[].status": "string",
			"/data/rows[].amount": "integer",
		},
	}
	best := selectBestNetworkCapture([]acquisition.NetworkAPICapture{narrowLookup, wideTable})
	if best.URL != wideTable.URL {
		t.Fatalf("expected wide data table API over narrow lookup array, got %+v", best)
	}
}
