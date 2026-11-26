package connector

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/testdb"
)

func TestSelectFocusedContentMultiTermAndTOCDownweight(t *testing.T) {
	toc := strings.Join([]string{
		"## Contents",
		"- Overview",
		"- Authentication",
		"- Rate Limit",
		"- Retry Backoff",
		"- Webhooks",
		"- SDK Reference",
	}, "\n")
	filler := strings.Repeat("General platform architecture documentation describing connectors and deployments. ", 30)
	body := "\n\n## Reliability Guide\n\nWhen upstream APIs return HTTP 429, configure rate limits and exponential backoff retry windows before tripping the circuit breaker.\n"
	doc := toc + "\n\n" + filler + body

	// 1. Multi-term query should find the prose section even when terms aren't contiguous.
	page, start, hits, mode, _, err := selectFocusedContent(doc, "rate limit retry backoff", 0, 400)
	if err != nil {
		t.Fatalf("selectFocusedContent failed: %v", err)
	}
	if hits == 0 || start == 0 || mode != "all_terms" || !strings.Contains(page, "exponential backoff") {
		t.Fatalf("expected multi-term focus to land on Reliability Guide prose, got start=%d hits=%d mode=%q page=%q", start, hits, mode, page)
	}

	// 2. Exact literal appearing in both TOC and prose should prefer prose over TOC.
	pageExact, startExact, hitsExact, modeExact, _, err := selectFocusedContent(doc, "Rate Limit", 0, 350)
	if err != nil {
		t.Fatalf("selectFocusedContent exact failed: %v", err)
	}
	if hitsExact < 2 || modeExact != "exact" || !strings.Contains(pageExact, "HTTP 429") || startExact < len(toc) {
		t.Fatalf("expected TOC downweight to prefer prose section over TOC, got start=%d hits=%d mode=%q page=%q", startExact, hitsExact, modeExact, pageExact)
	}

	// 3. Zero-hit focus must fall back cleanly to document lead with focus_hits=0 and mode="none".
	lead, leadStart, leadHits, leadMode, _, err := selectFocusedContent(doc, "nonexistent-symbol-xyz", 0, 200)
	if err != nil || leadStart != 0 || leadHits != 0 || leadMode != "none" || !strings.HasPrefix(lead, "## Contents") {
		t.Fatalf("expected 0-hit fallback to lead, got start=%d hits=%d mode=%q err=%v lead=%q", leadStart, leadHits, leadMode, err, lead)
	}

	// 4. Symbol-rich literal like C++ must still match exactly.
	codeDoc := filler + "\n\nWe benchmarked C++ and sync.OnceFunc under high contention.\n"
	symPage, _, symHits, symMode, _, err := selectFocusedContent(codeDoc, "C++", 0, 240)
	if err != nil || symHits != 1 || symMode != "exact" || !strings.Contains(symPage, "sync.OnceFunc") {
		t.Fatalf("expected exact symbol match for C++, got hits=%d mode=%q err=%v page=%q", symHits, symMode, err, symPage)
	}
}

type delayedStubRequester struct {
	delay time.Duration
	body  string
	ct    string
}

func (d delayedStubRequester) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	if strings.HasSuffix(opts.URL, "/robots.txt") {
		return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
	}
	if d.delay > 0 {
		select {
		case <-time.After(d.delay):
		case <-ctx.Done():
			return acquisition.Response{}, ctx.Err()
		}
	}
	return acquisition.Response{
		Body: d.body,
		Receipt: acquisition.Receipt{
			URL:     opts.URL,
			Status:  200,
			Headers: map[string]string{"content-type": d.ct},
		},
	}, nil
}
func (d delayedStubRequester) Close() {}

func TestCaptureEvidenceCleanMarkdownMultiTermAndRawHTMLPreserved(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	const htmlBody = `<html><body><main><div class="box" data-v-abc123><p>Primary service written in Golang handles concurrent pools.</p><p>Secondary runtime integrates MCP tool contracts cleanly.</p><!-- raw-audit-token --></div></main></body></html>`
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return delayedStubRequester{body: htmlBody, ct: "text/html; charset=utf-8"}, nil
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

	fetched, err := svc.FetchPage(context.Background(), FetchPageInput{URL: "https://docs.example.org/spec"})
	if err != nil {
		t.Fatal(err)
	}
	if fetched.FinalURL != "https://docs.example.org/spec" {
		t.Fatalf("expected FinalURL populated on FetchPageOutput, got %+v", fetched)
	}

	// 1. Verbatim phrase query must match clean Markdown without raw HTML tag noise.
	exactHit, err := svc.CaptureEvidence(context.Background(), CaptureEvidenceInput{
		CaptureRefs: []string{fetched.CaptureRef},
		Query:       "Primary service written in Golang handles concurrent pools.",
	})
	if err != nil || len(exactHit.Hits) != 1 || exactHit.Hits[0].MatchMode != "exact" {
		t.Fatalf("expected exact clean-Markdown evidence hit, got hits=%+v err=%v", exactHit.Hits, err)
	}
	if strings.Contains(exactHit.Hits[0].Snippet, "data-v-abc123") || !strings.Contains(exactHit.Hits[0].Snippet, "Golang") {
		t.Fatalf("expected clean readable snippet without raw HTML attributes, got %q", exactHit.Hits[0].Snippet)
	}

	// 2. Non-contiguous words across different sentences must NOT fabricate a false-positive verbatim hit.
	scattered, err := svc.CaptureEvidence(context.Background(), CaptureEvidenceInput{
		CaptureRefs: []string{fetched.CaptureRef},
		Query:       "Golang MCP",
	})
	if err != nil || len(scattered.Hits) != 0 {
		t.Fatalf("expected zero false-positive hits for non-contiguous literal query, got hits=%+v err=%v", scattered.Hits, err)
	}

	// 3. Explicit regex mode still supports non-contiguous cross-sentence matching when requested.
	regexHit, err := svc.CaptureEvidence(context.Background(), CaptureEvidenceInput{
		CaptureRefs: []string{fetched.CaptureRef},
		Query:       `(?s)Golang.*MCP`,
		Regex:       true,
	})
	if err != nil || len(regexHit.Hits) != 1 || regexHit.Hits[0].MatchMode != "regex" {
		t.Fatalf("expected regex evidence hit, got hits=%+v err=%v", regexHit.Hits, err)
	}

	// 4. Raw HTML markup query must still match archived raw bytes directly.
	rawHit, err := svc.CaptureEvidence(context.Background(), CaptureEvidenceInput{
		CaptureRefs: []string{fetched.CaptureRef},
		Query:       "<!-- raw-audit-token -->",
	})
	if err != nil || len(rawHit.Hits) != 1 || !strings.Contains(rawHit.Hits[0].Snippet, "<!-- raw-audit-token -->") {
		t.Fatalf("expected raw HTML comment verification preserved, got hits=%+v err=%v", rawHit.Hits, err)
	}
}

func TestDryRunHonorsWaitMSBudget(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return delayedStubRequester{
			delay: 350 * time.Millisecond,
			body:  `{"items":[{"id":"1","name":"ok"}]}`,
			ct:    "application/json",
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
	spec := `{"url_template":"https://slow.example.org/items","method":"GET","items_path":"/items"}`
	outSchema := json.RawMessage(`{"fields":[{"name":"id","type":"string","required":true}],"min_rows":1}`)

	// Tight WaitMS (150ms < 350ms upstream) must fail with deadline exceeded.
	if _, err := svc.DeployAndRun(context.Background(), DeployAndRunInput{
		SourceID:     "slow_api_budget",
		Executor:     ExecutorHTTPAPI,
		TargetURL:    "https://slow.example.org/items",
		SpecOrCode:   spec,
		OutputSchema: outSchema,
		DryRun:       true,
		WaitMS:       150,
	}, ""); err == nil {
		t.Fatal("expected dry_run with WaitMS=150 to time out against 350ms upstream")
	}

	// Sufficient WaitMS (1200ms > 350ms upstream) must succeed cleanly.
	res, err := svc.DeployAndRun(context.Background(), DeployAndRunInput{
		SourceID:     "slow_api_budget",
		Executor:     ExecutorHTTPAPI,
		TargetURL:    "https://slow.example.org/items",
		SpecOrCode:   spec,
		OutputSchema: outSchema,
		DryRun:       true,
		WaitMS:       1200,
	}, "");
	if err != nil || !res.OK || res.RowsCount != 1 {
		t.Fatalf("expected dry_run with WaitMS=1200 to pass, got res=%+v err=%v", res, err)
	}
}

func TestHTTPAPITemplateDoubleBraceAndUnresolvedPlaceholderFailFast(t *testing.T) {
	spec := APISpec{
		URLTemplate: "https://api.example.com/repos/{{owner}}/{{repo}}/releases?tag={tag}",
		Pagination:  "none",
	}
	got, err := buildAPIURL(spec, map[string]any{"owner": "acme", "repo": "demo", "tag": "v1.0"}, apiCursorState{Page: 1})
	if err != nil {
		t.Fatalf("expected double-brace and single-brace placeholders to expand cleanly, got %v", err)
	}
	if got != "https://api.example.com/repos/acme/demo/releases?tag=v1.0" {
		t.Fatalf("unexpected expanded URL: %q", got)
	}

	// Missing parameter must fail locally before issuing a doomed 404 request.
	_, err = buildAPIURL(spec, map[string]any{"owner": "acme"}, apiCursorState{Page: 1})
	if err == nil || !strings.Contains(err.Error(), "{{repo}}") || !strings.Contains(err.Error(), "{tag}") {
		t.Fatalf("expected clear unresolved placeholder error, got %v", err)
	}
}
