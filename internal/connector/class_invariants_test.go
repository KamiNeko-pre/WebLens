package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"gorelay/internal/acquisition"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/probe"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/testdb"
	"gorm.io/gorm"
)

type class3StubRequester struct {
	statusCode int
	body       string
	ct         string
	calls      *atomic.Int32
}

func (r class3StubRequester) FetchRequest(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	if strings.HasSuffix(opts.URL, "/robots.txt") {
		return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
	}
	if r.calls != nil {
		r.calls.Add(1)
	}
	hdrs := map[string]string{"content-type": r.ct}
	if r.statusCode == http.StatusTooManyRequests {
		hdrs["retry-after"] = "30"
	}
	return acquisition.Response{
		Body: r.body,
		Receipt: acquisition.Receipt{
			URL:          opts.URL,
			RequestedURL: opts.URL,
			Status:       r.statusCode,
			Headers:      hdrs,
		},
	}, nil
}
func (r class3StubRequester) Close() {}

type isolatedHTTPTestRenderer struct {
	*fetchgov.HTTPPageRenderer
}

func (isolatedHTTPTestRenderer) IsolatedBrowser() bool { return true }

// TestRealCircuitBreakerProbeAndFetchBrowserEscalation enforces Class 3 invariants
// using the REAL DomainGovernor and REAL SafeClient (no mocked GovernanceError):
//   - After plain-HTTP 403 trips CIRCUIT_OPEN, both Probe(use_browser="auto"|"always")
//     and FetchPage(use_browser="auto"|"always") seamlessly escalate to the isolated browser.
//   - Browser-wrapped <pre>{json}</pre> unwraps cleanly into json_api (Probe) and format="json" (Fetch).
//   - Plain-HTTP use_browser="never" remains blocked; 429 global rate-limit breaker blocks browser too.
func TestRealCircuitBreakerProbeAndFetchBrowserEscalation(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}

	var sidecarCalls atomic.Int32
	sidecar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sidecarCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"final_url": "https://api.strict.example/specs?items=2",
			"html":      `<html><head></head><body><pre>{"_links":{"next":{"href":"/specs?page=2"}},"specs":[{"id":"webauthn-2","title":"WebAuthn Level 2"}]}</pre></body></html>`,
		})
	}))
	defer sidecar.Close()

	var httpCalls atomic.Int32
	rawRenderer, err := fetchgov.NewHTTPPageRenderer(sidecar.URL, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	renderer := isolatedHTTPTestRenderer{HTTPPageRenderer: rawRenderer}
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.Renderer = renderer
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return class3StubRequester{
			statusCode: http.StatusForbidden,
			body:       `<html><title>Just a moment...</title><body>Access denied</body></html>`,
			ct:         "text/html",
			calls:      &httpCalls,
		}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer gov.Close()

	store := pipeline.NewStore(db, t.TempDir())
	svc, err := NewService(db, gov, store, ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	target := "https://api.strict.example/specs?items=2"

	// 1. Plain HTTP probe with use_browser="never" trips the real plain-HTTP circuit breaker.
	if _, err := svc.Prober.Probe(ctx, probe.ProbeRequest{URL: target, UseBrowser: "never"}); err == nil {
		t.Fatal("expected 403 block on use_browser=never")
	}
	// Second plain-HTTP call proves real CIRCUIT_OPEN now carries StatusCode=403.
	if _, err := svc.Prober.Probe(ctx, probe.ProbeRequest{URL: target, UseBrowser: "never"}); err == nil {
		t.Fatal("expected CIRCUIT_OPEN on second use_browser=never")
	} else if !fetchgov.IsPlainHTTPBlockError(err) {
		t.Fatalf("expected plain-HTTP CIRCUIT_OPEN to satisfy IsPlainHTTPBlockError, got %v", err)
	}

	// 2. Immediate Probe with use_browser="auto" must escalate via browser AND unwrap <pre>{json}</pre>.
	autoProbe, err := svc.Prober.Probe(ctx, probe.ProbeRequest{URL: target, UseBrowser: "auto", Reference: true})
	if err != nil {
		t.Fatalf("expected use_browser=auto to escalate past plain-HTTP CIRCUIT_OPEN, got %v", err)
	}
	if autoProbe.Kind != "json_api" || autoProbe.JSONSummary == nil || autoProbe.JSONSummary.ItemsPath != "/specs" {
		t.Fatalf("expected browser-wrapped JSON to unwrap as json_api /specs, got %+v", autoProbe)
	}
	if autoProbe.DraftAPISpec == nil || autoProbe.DraftAPISpec.Pagination == "" {
		t.Fatalf("expected valid DraftAPISpec from browser-unwrapped JSON, got %+v", autoProbe.DraftAPISpec)
	}

	// 3. Immediate Probe with use_browser="always" must bypass plain-HTTP breaker without touching plain HTTP.
	httpBefore := httpCalls.Load()
	alwaysProbe, err := svc.Prober.Probe(ctx, probe.ProbeRequest{URL: target, UseBrowser: "always"})
	if err != nil {
		t.Fatalf("expected use_browser=always to succeed past plain-HTTP CIRCUIT_OPEN, got %v", err)
	}
	if httpCalls.Load() != httpBefore {
		t.Fatalf("expected use_browser=always to skip plain HTTP fetch, calls went %d -> %d", httpBefore, httpCalls.Load())
	}
	if alwaysProbe.Kind != "json_api" {
		t.Fatalf("expected json_api from use_browser=always, got %+v", alwaysProbe)
	}

	// 4. FetchPage with use_browser="auto" must also escalate past plain-HTTP CIRCUIT_OPEN and return format="json".
	fetched, err := svc.FetchPage(ctx, FetchPageInput{URL: target, UseBrowser: "auto"})
	if err != nil {
		t.Fatalf("FetchPage(auto) failed past plain-HTTP CIRCUIT_OPEN: %v", err)
	}
	if fetched.Format != "json" || !strings.Contains(fetched.Content, `"webauthn-2"`) {
		t.Fatalf("expected unwrapped JSON format from browser capture, got format=%q content=%q", fetched.Format, fetched.Content)
	}

	// 5. Global 429 rate-limit circuit MUST still block browser escalation.
	rateCfg := fetchgov.DefaultConfig()
	rateCfg.RequestsPerSec, rateCfg.Burst = 100, 100
	rateCfg.Renderer = renderer
	rateCfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return class3StubRequester{statusCode: http.StatusTooManyRequests, body: "slow down", ct: "text/plain"}, nil
	}
	rateGov, err := fetchgov.NewSafeClient(rateCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rateGov.Close()
	rateProber := probe.NewProber(rateGov)
	if _, err := rateProber.Probe(ctx, probe.ProbeRequest{URL: "https://rl.strict.example/data", UseBrowser: "auto"}); err == nil {
		t.Fatal("expected 429 rate-limit error to NOT escalate to browser")
	}
	if _, err := rateProber.Probe(ctx, probe.ProbeRequest{URL: "https://rl.strict.example/data", UseBrowser: "always"}); err == nil {
		t.Fatal("expected global 429 circuit to block use_browser=always too")
	}
}

// TestHTTPAPIRefreshProbeRefParamInjectionAndReceiptFields enforces Class 1/2/5 invariants:
//   - probe_ref matches parameterized url_template + params even when target_url is omitted.
//   - "{param}" in field_mapping injects runtime params into every row.
//   - Forced refresh=true with 100% identical content hash reports true RecordsSaved == 2 (NOT 0).
//   - Deploy receipt fields retain declared nullable schema columns even when preview rows are null.
func TestHTTPAPIRefreshProbeRefParamInjectionAndReceiptFields(t *testing.T) {
	db := testdb.Open(t)
	if err := repository.MigrateTasks(db); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}

	body := `[{"ver":"1.0.0","note":null},{"ver":"2.0.0","note":null}]`
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return class3StubRequester{statusCode: 200, body: body, ct: "application/json"}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer gov.Close()

	store := pipeline.NewStore(db, t.TempDir())
	svc, err := NewService(db, gov, store, ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	svc.InlineExec = func(ctx context.Context, taskID uint64) error {
		var task taskmodel.CrawlTask
		if err := db.WithContext(ctx).First(&task, taskID).Error; err != nil {
			return err
		}
		if err := db.WithContext(ctx).Model(&taskmodel.CrawlTask{}).Where("id = ?", taskID).Updates(map[string]any{
			"status":    taskmodel.StatusRunning,
			"run_token": "tok-class-inv",
		}).Error; err != nil {
			return err
		}
		task.Status = taskmodel.StatusRunning
		task.RunToken = "tok-class-inv"
		execCtx, execCancel := context.WithCancel(ctx)
		persist, err := svc.ExecuteConnectorTask(execCtx, task)
		execCancel()
		if err != nil {
			return err
		}
		return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if persist != nil {
				if err := persist(tx); err != nil {
					return err
				}
			}
			return tx.Model(&taskmodel.CrawlTask{}).Where("id = ?", taskID).Updates(map[string]any{
				"status":             taskmodel.StatusSucceeded,
				"inflight_dedup_key": nil,
			}).Error
		})
	}

	ctx := context.Background()
	pr, err := svc.Prober.Probe(ctx, probe.ProbeRequest{URL: "https://pkg.example.org/v1/rails;rack.json?format=json&per_page=50&date=1985:2024", Reference: true})
	if err != nil || pr.ProbeRef == "" {
		t.Fatalf("probe failed: %+v err=%v", pr, err)
	}

	spec := `{"url_template":"https://pkg.example.org/v1/{gem}.json?format=json&per_page=50&date=1985:2024","items_path":"","pagination":"page","max_pages":1,"field_mapping":{"gem":"{gem}","version":"/ver","note":"/note"}}`
	inSchema := json.RawMessage(`{"type":"object","properties":{"gem":{"type":"string"}},"required":["gem"]}`)
	outSchema := json.RawMessage(`{"fields":[{"name":"gem","type":"string","required":true},{"name":"version","type":"string","required":true},{"name":"note","type":"string"}],"entity_keys":["gem","version"]}`)

	// Omit TargetURL on deploy — ProbeRef must match structurally even with ';'->'%3B', query reordering, and page=1!
	dep, err := svc.DeployAndRun(ctx, DeployAndRunInput{
		SourceID:     "pkg_versions_invariants",
		Executor:     ExecutorHTTPAPI,
		SpecOrCode:   spec,
		InputSchema:  inSchema,
		OutputSchema: outSchema,
		Params:       map[string]any{"gem": "rails;rack"},
		ProbeRef:     pr.ProbeRef,
		UseTrial:     true,
		DryRun:       false,
	}, "http://127.0.0.1:18080")
	if err != nil {
		t.Fatalf("deploy with parameterized url_template + probe_ref failed: %v", err)
	}
	if dep.RecordsSaved != 2 {
		t.Fatalf("expected initial deploy RecordsSaved=2, got %d", dep.RecordsSaved)
	}
	// Declared nullable field "note" must remain present in receipt.Fields even though both rows have note=null.
	if dep.Data == nil || !strings.Contains(strings.Join(dep.Data.Fields, ","), "note") {
		t.Fatalf("expected nullable declared field 'note' in deploy receipt fields, got %+v", dep.Data)
	}

	// Verify "{gem}" parameter was injected into every row.
	view, err := svc.ProjectJobView(ctx, JobProgress{JobID: dep.JobID, SourceID: dep.SourceID, Version: 1, Status: "succeeded"}, pipeline.RecordQuery{IncludeProvenance: true})
	if err != nil || len(view.Rows) != 2 || view.Rows[0]["gem"] != "rails;rack" {
		t.Fatalf("expected {gem} injected as 'rails;rack', got rows=%+v err=%v", view.Rows, err)
	}

	// Forced live refresh with 100% identical payload must STILL report RecordsSaved == 2 (NOT 0!).
	refreshed, err := svc.RunConnector(ctx, RunConnectorInput{
		SourceID:     "pkg_versions_invariants",
		Params:       map[string]any{"gem": "rails;rack"},
		ForceRefresh: true,
		RequireJob:   true,
	}, "http://127.0.0.1:18080")
	if err != nil {
		t.Fatalf("forced refresh failed: %v", err)
	}
	if refreshed.RecordsSaved != 2 {
		t.Fatalf("expected forced refresh with identical hash to report RecordsSaved=2, got %d", refreshed.RecordsSaved)
	}
	prog, err := svc.JobProgress(ctx, refreshed.JobID, 0)
	if err != nil || prog.RecordsSaved != 2 {
		t.Fatalf("expected JobProgress.RecordsSaved=2 on refreshed job, got %+v err=%v", prog, err)
	}
}

type multiPageHTMLRequester struct {
	pages map[string]struct {
		body string
		ct   string
	}
}

func (m multiPageHTMLRequester) FetchRequest(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	if strings.HasSuffix(opts.URL, "/robots.txt") {
		return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
	}
	p, ok := m.pages[opts.URL]
	if !ok {
		return acquisition.Response{Receipt: acquisition.Receipt{URL: opts.URL, Status: 404}}, nil
	}
	return acquisition.Response{
		Body: p.body,
		Receipt: acquisition.Receipt{
			URL:          opts.URL,
			RequestedURL: opts.URL,
			Status:       200,
			Headers:      map[string]string{"content-type": p.ct},
		},
	}, nil
}
func (m multiPageHTMLRequester) Close() {}

// TestLuaAutoProvenanceSingleAndMultiPageWithoutSourceURLHack enforces Class 5 invariants:
// Lua connectors using feed_parse or multi-page html_select automatically get accurate
// per-row _capture_ref AND _source_url without needing any manual source_url boilerplate.
func TestLuaAutoProvenanceSingleAndMultiPageWithoutSourceURLHack(t *testing.T) {
	db := testdb.Open(t)
	if err := repository.MigrateTasks(db); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}

	req := multiPageHTMLRequester{pages: map[string]struct {
		body string
		ct   string
	}{
		"https://news.example.org/feed.xml": {
			ct:   "application/rss+xml",
			body: `<?xml version="1.0"?><rss version="2.0"><channel><title>Eng</title><item><guid>g1</guid><title>Release 1</title><link>https://news.example.org/r1</link><pubDate>Mon, 01 Nov 2026 00:00:00 GMT</pubDate></item></channel></rss>`,
		},
		"https://news.example.org/list?page=1": {
			ct:   "text/html; charset=utf-8",
			body: `<html><body><table><tr><td class="id">p1-a</td><td class="t">First Page Notice</td></tr></table></body></html>`,
		},
		"https://news.example.org/list?page=2": {
			ct:   "text/html; charset=utf-8",
			body: `<html><body><table><tr><td class="id">p2-a</td><td class="t">Second Page Notice</td></tr></table></body></html>`,
		},
	}}

	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) { return req, nil }
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer gov.Close()
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := NewService(db, gov, store, ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Single-page RSS Lua script (does NOT emit source_url!).
	feedLua := `
local res = http_request({url = TARGET_URL})
local entries = feed_parse(res.body)
return true, {items = entries}
`
	depFeed, err := svc.DeployAndRun(ctx, DeployAndRunInput{
		SourceID:     "lua_single_feed_prov",
		Executor:     ExecutorLuaSandbox,
		TargetURL:    "https://news.example.org/feed.xml",
		SpecOrCode:   feedLua,
		OutputSchema: json.RawMessage(`{"fields":[{"name":"id","type":"string","required":true},{"name":"title","type":"string","required":true}],"entity_keys":["id"]}`),
		UseTrial:     true,
		DryRun:       false,
	}, "http://127.0.0.1:18080")
	if err != nil {
		t.Fatalf("deploy single-page feed lua failed: %v", err)
	}
	feedView, err := svc.ProjectJobView(ctx, JobProgress{JobID: depFeed.JobID, SourceID: depFeed.SourceID, Version: 1, Status: "succeeded"}, pipeline.RecordQuery{IncludeProvenance: true})
	if err != nil || len(feedView.Rows) != 1 {
		t.Fatalf("feed view failed: %+v err=%v", feedView, err)
	}
	if ref, _ := feedView.Rows[0]["_capture_ref"].(string); !strings.HasPrefix(ref, "cap_") {
		t.Fatalf("expected _capture_ref on single-page lua row, got %+v", feedView.Rows[0])
	}
	if src, _ := feedView.Rows[0]["_source_url"].(string); src != "https://news.example.org/feed.xml" {
		t.Fatalf("expected auto-populated _source_url on single-page lua row, got %q", src)
	}

	// 2. Multi-page HTML table Lua script returning rows from 2 URLs WITHOUT emitting source_url!
	multiLua := `
local items = {}
for p = 1, 2 do
  local res = http_request({url = "https://news.example.org/list?page=" .. tostring(p)})
  local rows = html_select(res.body, "table tr", {id = "td.id", title = "td.t"})
  for _, r in ipairs(rows) do
    table.insert(items, r)
  end
end
return true, {items = items}
`
	depMulti, err := svc.DeployAndRun(ctx, DeployAndRunInput{
		SourceID:     "lua_multi_html_prov",
		Executor:     ExecutorLuaSandbox,
		TargetURL:    "https://news.example.org/list?page=1",
		SpecOrCode:   multiLua,
		OutputSchema: json.RawMessage(`{"fields":[{"name":"id","type":"string","required":true},{"name":"title","type":"string","required":true}],"entity_keys":["id"]}`),
		UseTrial:     true,
		DryRun:       false,
	}, "http://127.0.0.1:18080")
	if err != nil {
		t.Fatalf("deploy multi-page html lua failed: %v", err)
	}
	multiView, err := svc.ProjectJobView(ctx, JobProgress{JobID: depMulti.JobID, SourceID: depMulti.SourceID, Version: 1, Status: "succeeded"}, pipeline.RecordQuery{OrderBy: "id", IncludeProvenance: true})
	if err != nil || len(multiView.Rows) != 2 {
		t.Fatalf("multi-page view failed: %+v err=%v", multiView, err)
	}
	if multiView.Rows[0]["_source_url"] != "https://news.example.org/list?page=1" || multiView.Rows[1]["_source_url"] != "https://news.example.org/list?page=2" {
		t.Fatalf("expected distinct per-page _source_url on multi-page lua rows, got %+v", multiView.Rows)
	}
	if multiView.Rows[0]["_capture_ref"] == "" || multiView.Rows[1]["_capture_ref"] == "" || multiView.Rows[0]["_capture_ref"] == multiView.Rows[1]["_capture_ref"] {
		t.Fatalf("expected distinct non-empty per-page _capture_ref on multi-page lua rows, got %+v", multiView.Rows)
	}
}

// TestHTMLRenderingFidelityFocusPagingAndEvidencePrecision enforces Class 4 invariants:
//   - 2<sup>62</sup>-4 renders as 2^62-4 (never 262-4).
//   - HTML source wraps inside <p> collapse cleanly (no \n\n shattering normative phrases).
//   - Tables keep cells on one row; spec <div class="head"> is preserved alongside <main>.
//   - FetchPage at EOF returns Truncated=false and TotalBytes; focus works with offset>0
//     and never returns OR-token spam when missing.
//   - CaptureEvidence literal mode matches line-wrapped phrases verbatim and never
//     fabricates false positives in unrelated paragraphs.
func TestHTMLRenderingFidelityFocusPagingAndEvidencePrecision(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}

	specHTML := fmt.Sprintf(`<html><body>
<div class="head"><h1>HTTP/3 Specification</h1><p>RFC 9114 Standard</p></div>
<main>
<section id="sec-4-2"><h2>Section 4.2 HTTP Fields</h2>
<p>This section defines field formatting. Malformed messages MUST be treated as a stream error.</p>
<p>The Connection header field has no meaning in HTTP/3 and MUST NOT be transmitted.</p>
<table><tr><th>Code</th><th>Name</th></tr><tr><td>0x104</td><td>H3_CLOSED_CRITICAL_STREAM</td></tr></table>
</section>
<section id="sec-5-2"><h2>Section 5.2 GOAWAY</h2>
<p>The maximum stream identifier is 2<sup>62</sup>-4 and frame limit is 2<sup>62</sup>-1.</p>
<p>%s</p>
</section>
<section id="sec-6-2-1"><h2>Section 6.2.1 Control Streams</h2>
<p>If either
control stream is closed at any point, this MUST
be treated as a connection
error of type H3_CLOSED_CRITICAL_STREAM.</p>
<p>Secondary GOAWAY notice near the tail of the document.</p>
</section>
</main></body></html>`, strings.Repeat("Normative transport framing prose describing stream lifecycles. ", 30))

	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return class3StubRequester{statusCode: 200, body: specHTML, ct: "text/html; charset=utf-8"}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer gov.Close()
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := NewService(db, gov, store, ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Render fidelity: 2^62-4, header preserved, clean single-line table, no \n\n phrase split.
	full, err := svc.FetchPage(ctx, FetchPageInput{URL: "https://specs.example.org/rfc9114.html", MaxBytes: 65536})
	if err != nil {
		t.Fatal(err)
	}
	if full.Truncated || full.NextOffset != 0 || full.TotalBytes != len(full.Content) {
		t.Fatalf("expected full single-page fetch Truncated=false TotalBytes=%d, got %+v", len(full.Content), full)
	}
	if !strings.Contains(full.Content, "2^62-4") || strings.Contains(full.Content, "262-4") {
		t.Fatalf("expected exponent preserved as 2^62-4, got %q", full.Content)
	}
	if !strings.Contains(full.Content, "HTTP/3 Specification") || !strings.Contains(full.Content, "RFC 9114 Standard") {
		t.Fatalf("expected spec <div class=\"head\"> preserved alongside <main>, got %q", full.Content)
	}
	if !strings.Contains(full.Content, "0x104 | H3_CLOSED_CRITICAL_STREAM") {
		t.Fatalf("expected table row kept on a single horizontal line, got %q", full.Content)
	}
	if !strings.Contains(full.Content, "this MUST be treated as a connection error of type H3_CLOSED_CRITICAL_STREAM") {
		t.Fatalf("expected HTML line wraps inside <p> collapsed into spaces, got %q", full.Content)
	}

	// 2. Paging to EOF with offset>0 must report Truncated=false and NextOffset=0!
	page1, err := svc.FetchPage(ctx, FetchPageInput{CaptureRef: full.CaptureRef, MaxBytes: 1500})
	if err != nil || !page1.Truncated || page1.NextOffset == 0 {
		t.Fatalf("expected truncated first chunk, got %+v err=%v", page1, err)
	}
	tail, err := svc.FetchPage(ctx, FetchPageInput{CaptureRef: full.CaptureRef, Offset: page1.NextOffset, MaxBytes: 65536})
	if err != nil || tail.Truncated || tail.NextOffset != 0 || tail.TotalBytes != full.TotalBytes {
		t.Fatalf("expected EOF chunk with offset>0 to report Truncated=false NextOffset=0 TotalBytes=%d, got %+v err=%v", full.TotalBytes, tail, err)
	}

	// 3. focus with offset>0 must jump forward to later occurrence, and missing focus must NOT OR-spam!
	laterFocus, err := svc.FetchPage(ctx, FetchPageInput{CaptureRef: full.CaptureRef, Offset: 1000, Focus: "GOAWAY", MaxBytes: 600})
	if err != nil || laterFocus.FocusHits == 0 || !strings.Contains(laterFocus.Content, "Secondary GOAWAY notice") {
		t.Fatalf("expected focus with offset>0 to locate later GOAWAY occurrence, got offset=%d hits=%d content=%q err=%v", laterFocus.Offset, laterFocus.FocusHits, laterFocus.Content, err)
	}
	missFocus, err := svc.FetchPage(ctx, FetchPageInput{CaptureRef: full.CaptureRef, Focus: "W3C Recommendation", MaxBytes: 400})
	if err != nil || missFocus.FocusHits != 0 || missFocus.FocusMatchMode != "none" {
		t.Fatalf("expected missing focus to return 0 hits and mode='none' (no OR-token spam), got hits=%d mode=%q err=%v", missFocus.FocusHits, missFocus.FocusMatchMode, err)
	}

	// 4. Evidence literal verification MUST match §6.2.1 verbatim (never §4.2 false positive!).
	ev, err := svc.CaptureEvidence(ctx, CaptureEvidenceInput{
		CaptureRefs: []string{full.CaptureRef},
		Query:       "this MUST be treated as a connection",
	})
	if err != nil || len(ev.Hits) != 1 {
		t.Fatalf("expected exactly 1 verbatim hit in §6.2.1, got hits=%+v err=%v", ev.Hits, err)
	}
	if !strings.Contains(ev.Hits[0].Snippet, "H3_CLOSED_CRITICAL_STREAM") || ev.Hits[0].MatchMode != "exact" {
		t.Fatalf("expected §6.2.1 verbatim hit with match_mode=exact, got %+v", ev.Hits[0])
	}
}
