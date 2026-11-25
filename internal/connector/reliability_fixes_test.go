package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/testdb"
	"gorm.io/gorm"
)

type reliabilityRequesterFunc func(context.Context, acquisition.RequestOptions) (acquisition.Response, error)

func (f reliabilityRequesterFunc) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	return f(ctx, opts)
}
func (f reliabilityRequesterFunc) Close() {}

type reliabilityRendererFunc func(context.Context, fetchgov.RenderRequest) (fetchgov.RenderResult, error)

func (f reliabilityRendererFunc) RenderAndSniff(ctx context.Context, req fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
	return f(ctx, req)
}
func (f reliabilityRendererFunc) IsolatedBrowser() bool { return true }

func newReliabilityTestService(t *testing.T, fetcher func(context.Context, acquisition.RequestOptions) (acquisition.Response, error), renderer func(context.Context, fetchgov.RenderRequest) (fetchgov.RenderResult, error)) (*Service, *gorm.DB) {
	t.Helper()
	db := testdb.Open(t)
	if err := repository.MigrateTasks(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	cfg := fetchgov.DefaultConfig()
	cfg.RespectRobots = false
	if fetcher != nil {
		cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
			return reliabilityRequesterFunc(fetcher), nil
		}
	}
	if renderer != nil {
		cfg.Renderer = reliabilityRendererFunc(renderer)
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := NewService(db, client, store, ServiceConfig{RespectRobots: false})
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
			"run_token": "tok-test",
		}).Error; err != nil {
			return err
		}
		task.Status = taskmodel.StatusRunning
		task.RunToken = "tok-test"
		// Mirror worker/processor.go:153-161 exactly: execCtx is canceled BEFORE
		// CompleteCrawlTask invokes persist(tx), ensuring persist(tx) never leaks execCtx.
		execCtx, execCancel := context.WithCancel(ctx)
		persist, err := svc.ExecuteConnectorTask(execCtx, task)
		execCancel()
		if err != nil {
			_ = db.WithContext(ctx).Model(&taskmodel.CrawlTask{}).Where("id = ?", taskID).Updates(map[string]any{
				"status":             taskmodel.StatusFailed,
				"last_error":         err.Error(),
				"inflight_dedup_key": nil,
			}).Error
			return err
		}
		return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if persist != nil {
				if err := persist(tx); err != nil {
					return err
				}
			}
			now := time.Now().UTC()
			return tx.Model(&taskmodel.CrawlTask{}).Where("id = ?", taskID).Updates(map[string]any{
				"status":             taskmodel.StatusSucceeded,
				"finished_at":        now,
				"inflight_dedup_key": nil,
			}).Error
		})
	}
	return svc, db
}

func TestFailedMultiPageRefreshDoesNotMutatePublishedSource(t *testing.T) {
	var round atomic.Int32
	round.Store(1)

	fetcher := func(_ context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
		r := round.Load()
		isPage2 := strings.Contains(req.URL, "page=2")
		switch r {
		case 1:
			if !isPage2 {
				return acquisition.Response{
					Body:    `{"items":[{"id":"e1","val":"v1_good"}],"has_more":true}`,
					Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			}
			return acquisition.Response{
				Body:    `{"items":[{"id":"e2","val":"v1_good"}],"has_more":false}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		case 2:
			if !isPage2 {
				return acquisition.Response{
					Body:    `{"items":[{"id":"e1","val":"v2_dirty"},{"id":"e3","val":"v2_orphan"}],"has_more":true}`,
					Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			}
			return acquisition.Response{
				Body:    `upstream internal error`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 500, Headers: map[string]string{"content-type": "text/plain"}},
			}, nil
		default:
			if !isPage2 {
				return acquisition.Response{
					Body:    `{"items":[{"id":"e1","val":"v3_clean"}],"has_more":true}`,
					Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			}
			return acquisition.Response{
				Body:    `{"items":[{"id":"e2","val":"v3_clean"}],"has_more":false}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		}
	}

	svc, _ := newReliabilityTestService(t, fetcher, nil)
	ctx := context.Background()

	spec := APISpec{
		URLTemplate:    "https://api.example.org/items?page={page}",
		Method:         http.MethodGet,
		ItemsPath:      "/items",
		Pagination:     "page",
		NextCursorPath: "/has_more",
		MaxPages:       2,
	}
	specRaw, _ := json.Marshal(spec)
	outSchema := json.RawMessage(`{"fields":[{"name":"id","type":"string","required":true},{"name":"val","type":"string","required":true}],"entity_keys":["id"],"min_rows":2}`)

	// Round 1: initial 2-page deploy succeeds and publishes e1=v1_good, e2=v1_good.
	res1, err := svc.DeployAndRun(ctx, DeployAndRunInput{
		SourceID:     "atomic_src",
		Executor:     ExecutorHTTPAPI,
		TargetURL:    spec.URLTemplate,
		SpecOrCode:   string(specRaw),
		OutputSchema: outSchema,
		WaitMS:       2000,
	}, "")
	if err != nil || res1.Status != string(taskmodel.StatusSucceeded) {
		t.Fatalf("round 1 deploy failed: res=%+v err=%v", res1, err)
	}
	_, body1, err := svc.Pipeline.ExportRecords(ctx, "atomic_src", 0, "json")
	if err != nil || !strings.Contains(body1, "v1_good") || !strings.Contains(body1, `"total": 2`) {
		t.Fatalf("round 1 source export mismatch: err=%v body=%s", err, body1)
	}

	// Round 2: page 1 produces dirty rows, page 2 returns HTTP 500 -> whole refresh fails.
	round.Store(2)
	res2, err := svc.RunConnector(ctx, RunConnectorInput{
		SourceID:     "atomic_src",
		ForceRefresh: true,
		WaitMS:       2000,
	}, "")
	if err == nil && res2.Status != string(taskmodel.StatusFailed) {
		t.Fatalf("expected round 2 failure, got res=%+v err=%v", res2, err)
	}
	_, body2, err := svc.Pipeline.ExportRecords(ctx, "atomic_src", 0, "json")
	if err != nil {
		t.Fatalf("round 2 export error: %v", err)
	}
	if strings.Contains(body2, "v2_dirty") || strings.Contains(body2, "v2_orphan") {
		t.Fatalf("CRITICAL: failed multi-page refresh leaked page-1 mutations into published source:\n%s", body2)
	}
	if !strings.Contains(body2, "v1_good") || !strings.Contains(body2, `"total": 2`) {
		t.Fatalf("expected published v1_good snapshot intact after failed refresh, got:\n%s", body2)
	}

	// Round 3: succeeding 2-page refresh atomically promotes BOTH pages to is_current=true.
	round.Store(3)
	res3, err := svc.RunConnector(ctx, RunConnectorInput{
		SourceID:     "atomic_src",
		ForceRefresh: true,
		WaitMS:       2000,
	}, "")
	if err != nil || res3.Status != string(taskmodel.StatusSucceeded) {
		t.Fatalf("round 3 refresh failed: res=%+v err=%v", res3, err)
	}
	_, body3, err := svc.Pipeline.ExportRecords(ctx, "atomic_src", 0, "json")
	if err != nil {
		t.Fatalf("round 3 export error: %v", err)
	}
	if strings.Contains(body3, "v1_good") || strings.Contains(body3, "v2_dirty") || !strings.Contains(body3, "v3_clean") || !strings.Contains(body3, `"total": 2`) {
		t.Fatalf("expected clean atomic promotion to v3_clean, got:\n%s", body3)
	}
}

func TestCanaryProbeRecordsAuditTrailParamsAndBatchBeyondTen(t *testing.T) {
	fetcher := func(_ context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
		return acquisition.Response{
			Body:    `{"items":[{"id":"1","title":"ok"}]}`,
			Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
		}, nil
	}
	svc, db := newReliabilityTestService(t, fetcher, nil)
	svc.InlineExec = nil // leave jobs queued so we verify canary triggering cleanly
	ctx := context.Background()

	staleAt := time.Now().UTC().Add(-12 * time.Hour)
	usedAt := time.Now().UTC().Add(-1 * time.Hour)

	createConn := func(id, inSchema, lastParams string) {
		c := Connector{
			SourceID:       id,
			Kind:           KindData,
			Executor:       ExecutorHTTPAPI,
			Domain:         "api.example.org",
			URLPattern:     "https://api.example.org/" + id,
			ActiveVersion:  1,
			Status:         StatusActive,
			LastParamsJSON: lastParams,
			LastVerifiedAt: &staleAt,
			LastUsedAt:     &usedAt,
		}
		v := ConnectorVersion{
			SourceID:     id,
			Version:      1,
			Executor:     ExecutorHTTPAPI,
			ArtifactHash: "h-" + id,
			SpecOrCode:   `{"url_template":"https://api.example.org/` + id + `","method":"GET","items_path":"/items"}`,
			TargetURL:    "https://api.example.org/" + id,
			InputSchema:  inSchema,
			OutputSchema: `{"fields":[{"name":"id","type":"string","required":true}]}`,
		}
		if err := db.Create(&c).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&v).Error; err != nil {
			t.Fatal(err)
		}
	}

	for i := 1; i <= 10; i++ {
		createConn("plain_"+string(rune('a'+i-1)), "", "")
	}
	reqSchema := `{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}`
	createConn("param_with_saved", reqSchema, `{"q":"golang"}`)
	createConn("param_missing", reqSchema, "")

	if err := svc.ProbeHotConnectorsOnce(ctx, 24*time.Hour, 6*time.Hour); err != nil {
		t.Fatalf("ProbeHotConnectorsOnce failed: %v", err)
	}

	runs, err := svc.ListCanaryRuns(ctx, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 12 {
		t.Fatalf("expected 12 per-source canary runs (>10 cap removed), got %d", len(runs))
	}
	statusBySource := make(map[string]CanaryCheckRun, len(runs))
	for _, r := range runs {
		statusBySource[r.SourceID] = r
	}
	if r := statusBySource["param_with_saved"]; r.Status != CanaryStatusTriggered || r.JobID == 0 {
		t.Fatalf("expected parameterized source with saved params to trigger cleanly, got %+v", r)
	}
	if r := statusBySource["param_missing"]; r.Status != CanaryStatusSkippedMissingParams || r.Error == "" {
		t.Fatalf("expected missing-param source to record skipped_missing_params, got %+v", r)
	}

	page, err := svc.ListSources(ctx, ListSourcesInput{SourceID: "param_missing"})
	if err != nil || len(page.Connectors) != 1 || page.Connectors[0].LastCanaryStatus != CanaryStatusSkippedMissingParams {
		t.Fatalf("expected ListSources to expose last_canary_status, got %+v err=%v", page, err)
	}
}

func TestFetchPageAutoEscalatesHTTP403ToBrowserAndFlagsBlockedGate(t *testing.T) {
	httpCalls := 0
	fetcher := func(_ context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
		httpCalls++
		if strings.Contains(req.URL, "/rate-limited") {
			return acquisition.Response{
				Body:    "too many requests",
				Receipt: acquisition.Receipt{URL: req.URL, Status: 429, Headers: map[string]string{"retry-after": "30"}},
			}, nil
		}
		return acquisition.Response{
			Body:    "<html><body>Forbidden</body></html>",
			Receipt: acquisition.Receipt{URL: req.URL, Status: 403, Headers: map[string]string{"content-type": "text/html"}},
		}, nil
	}
	renderer := func(_ context.Context, req fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
		if strings.Contains(req.URL, "/gated") {
			return fetchgov.RenderResult{
				FinalURL: "https://example.org/security.html?callback=https%3A%2F%2Fexample.org%2Fgated",
				HTML:     `<html><head><title>Security Check</title></head><body><div id="app"></div></body></html>`,
			}, nil
		}
		return fetchgov.RenderResult{
			FinalURL: req.URL,
			HTML:     `<html><body><main><h1>Rendered Article</h1><p>Browser escalation succeeded cleanly.</p></main></body></html>`,
		}, nil
	}

	svc, _ := newReliabilityTestService(t, fetcher, renderer)
	ctx := context.Background()

	// 1. Plain HTTP 403 auto-escalates to browser in auto mode without 60s wait.
	out, err := svc.FetchPage(ctx, FetchPageInput{URL: "https://example.org/spec", UseBrowser: "auto"})
	if err != nil {
		t.Fatalf("expected auto-browser escalation to succeed on 403, got err=%v", err)
	}
	if !strings.Contains(out.Content, "Browser escalation succeeded cleanly") || out.Blocked {
		t.Fatalf("unexpected auto-escalated content: %+v", out)
	}
	if len(out.Warnings) == 0 || !strings.Contains(strings.Join(out.Warnings, " "), "automatically rendered via isolated browser") {
		t.Fatalf("expected escalation warning, got %v", out.Warnings)
	}

	// 2. Access-gated HTML sets Blocked=true explicitly.
	gatedOut, err := svc.FetchPage(ctx, FetchPageInput{URL: "https://example.org/gated", UseBrowser: "always"})
	if err != nil {
		t.Fatalf("expected gated fetch to return capture with Blocked=true, got err=%v", err)
	}
	if !gatedOut.Blocked {
		t.Fatalf("expected Blocked=true on access gate page, got %+v", gatedOut)
	}

	// 3. HTTP 429 rate-limit must NOT bypass rate-limit circuit via browser escalation.
	_, err = svc.FetchPage(ctx, FetchPageInput{URL: "https://rate.example.org/rate-limited", UseBrowser: "auto"})
	var ge *fetchgov.GovernanceError
	if !errors.As(err, &ge) || ge.Code != fetchgov.ErrCodeRateLimited {
		t.Fatalf("expected ERR_RATE_LIMITED without browser escalation on 429, got %v", err)
	}
}

func TestHTTPAPIHeaderValidationContentTypeInferenceAndItemsPathPreview(t *testing.T) {
	var seenContentType string
	fetchFn := func(_ context.Context, req fetchgov.FetchRequest) (acquisition.Response, error) {
		seenContentType = req.Headers["Content-Type"]
		return acquisition.Response{
			Body:    `{"code":0,"payload":{"rows":[]}}`,
			Receipt: acquisition.Receipt{URL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
		}, nil
	}

	// 1. Invalid header key fails fast before HTTP dial.
	_, _, err := executeHTTPAPIWithFetch(context.Background(), nil, APISpec{
		URLTemplate: "https://api.example.org/search",
		Method:      http.MethodPost,
		Headers:     map[string]string{`"content-type"`: "application/json"},
	}, nil, "", 1, nil, fetchFn)
	if err == nil || !strings.Contains(err.Error(), "invalid HTTP header field name") {
		t.Fatalf("expected fast header validation error, got %v", err)
	}

	// 2. Auto-infers Content-Type on POST JSON body + missing items_path includes root keys & preview.
	_, _, err = executeHTTPAPIWithFetch(context.Background(), nil, APISpec{
		URLTemplate:  "https://api.example.org/search",
		Method:       http.MethodPost,
		BodyTemplate: `{"q":"go"}`,
		ItemsPath:    "/missing/list",
	}, nil, "", 1, nil, fetchFn)
	if seenContentType != "application/json" {
		t.Fatalf("expected inferred Content-Type application/json, got %q", seenContentType)
	}
	if err == nil || !strings.Contains(err.Error(), "root object keys: [code, payload]") || !strings.Contains(err.Error(), "preview:") {
		t.Fatalf("expected rich items_path diagnostic error, got %v", err)
	}
}

func TestNormalizeLuaProvenanceBindsSingleScriptFetch(t *testing.T) {
	primaryEv := acquisition.Response{Body: "<html>shell</html>", Receipt: acquisition.Receipt{URL: "https://jobs.example.org/list", Status: 200}}
	apiEv := acquisition.Response{Body: `{"data":[]}`, Receipt: acquisition.Receipt{URL: "https://jobs.example.org/api/search", Status: 200}}
	rows := []map[string]any{
		{"title": "Backend Intern", "source_url": "https://jobs.example.org/detail/42"},
	}
	normalizeLuaProvenance(rows, []acquisition.Response{primaryEv, apiEv}, "https://jobs.example.org/list", true)
	if rows[0]["_evidence_url"] != "https://jobs.example.org/api/search" {
		t.Fatalf("expected _evidence_url bound to single script fetch, got %+v", rows[0])
	}

	// Multiple distinct script fetches without _evidence_url must NOT guess.
	apiEv2 := acquisition.Response{Body: `{"data":[]}`, Receipt: acquisition.Receipt{URL: "https://jobs.example.org/api/search?page=2", Status: 200}}
	multiRows := []map[string]any{{"title": "Intern"}}
	normalizeLuaProvenance(multiRows, []acquisition.Response{primaryEv, apiEv, apiEv2}, "https://jobs.example.org/list", true)
	if _, exists := multiRows[0]["_evidence_url"]; exists {
		t.Fatalf("must not guess _evidence_url across multiple distinct script fetches: %+v", multiRows[0])
	}
}

func TestParameterizedReuseAndZeroBasedPaginationAfterExecCancel(t *testing.T) {
	var seenURLs []string
	fetcher := func(_ context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
		seenURLs = append(seenURLs, req.URL)
		switch {
		case strings.Contains(req.URL, "q=go") && strings.Contains(req.URL, "page=0"):
			return acquisition.Response{
				Body:    `{"hits":[{"id":"go0","title":"Go Page 0"}]}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		case strings.Contains(req.URL, "q=go") && strings.Contains(req.URL, "page=1"):
			return acquisition.Response{
				Body:    `{"hits":[{"id":"go1","title":"Go Page 1"}]}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		case strings.Contains(req.URL, "q=rust") && strings.Contains(req.URL, "page=0"):
			return acquisition.Response{
				Body:    `{"hits":[{"id":"rs0","title":"Rust Page 0"}]}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		case strings.Contains(req.URL, "q=rust") && strings.Contains(req.URL, "page=1"):
			return acquisition.Response{
				Body:    `{"hits":[{"id":"rs1","title":"Rust Page 1"}]}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		default:
			return acquisition.Response{
				Body:    `{"hits":[]}`,
				Receipt: acquisition.Receipt{URL: req.URL, RequestedURL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
			}, nil
		}
	}

	svc, _ := newReliabilityTestService(t, fetcher, nil)
	ctx := context.Background()
	zero := 0
	spec := APISpec{
		URLTemplate: "https://api.example.org/search?q={q}&page={page}",
		Method:      http.MethodGet,
		ItemsPath:   "/hits",
		Pagination:  "page",
		StartPage:   &zero,
		MaxPages:    2,
	}
	specRaw, _ := json.Marshal(spec)
	inSchema := json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}`)
	outSchema := json.RawMessage(`{"fields":[{"name":"id","type":"string","required":true},{"name":"title","type":"string","required":true}],"entity_keys":["id"],"min_rows":2}`)

	// 1. Deploy 0-indexed multi-page source (pages 0 and 1).
	res1, err := svc.DeployAndRun(ctx, DeployAndRunInput{
		SourceID:     "zero_page_src",
		Executor:     ExecutorHTTPAPI,
		TargetURL:    "https://api.example.org/search?q=go&page=0",
		SpecOrCode:   string(specRaw),
		InputSchema:  inSchema,
		OutputSchema: outSchema,
		Params:       map[string]any{"q": "go"},
		WaitMS:       2000,
	}, "")
	if err != nil || res1.Status != string(taskmodel.StatusSucceeded) {
		t.Fatalf("deploy failed: res=%+v err=%v", res1, err)
	}

	// Verify url_pattern exposes the parameterized template, not concrete q=go.
	listPage, err := svc.ListSources(ctx, ListSourcesInput{SourceID: "zero_page_src"})
	if err != nil || len(listPage.Connectors) != 1 || !strings.Contains(listPage.Connectors[0].URLPattern, "{q}") {
		t.Fatalf("expected parameterized url_pattern in ListSources, got %+v err=%v", listPage, err)
	}

	// 2. Parameterized api_reuse with q=rust MUST succeed even though execCtx is canceled before persist(tx)!
	res2, err := svc.RunConnector(ctx, RunConnectorInput{
		SourceID:     "zero_page_src",
		Params:       map[string]any{"q": "rust"},
		ForceRefresh: true,
		WaitMS:       2000,
	}, "")
	if err != nil || res2.Status != string(taskmodel.StatusSucceeded) || res2.RecordsSaved != 2 {
		t.Fatalf("api_reuse with new params failed after execCancel: res=%+v err=%v", res2, err)
	}
	// Verify page=0 was actually fetched for both go and rust.
	sawGo0, sawRust0 := false, false
	for _, u := range seenURLs {
		if strings.Contains(u, "q=go") && strings.Contains(u, "page=0") {
			sawGo0 = true
		}
		if strings.Contains(u, "q=rust") && strings.Contains(u, "page=0") {
			sawRust0 = true
		}
	}
	if !sawGo0 || !sawRust0 {
		t.Fatalf("expected start_page=0 requests for go and rust, got %v", seenURLs)
	}
}

func TestCaptureEvidenceNoStopwordFalsePositiveMultiHitAndBatchQueries(t *testing.T) {
	svc, db := newReliabilityTestService(t, nil, nil)
	ctx := context.Background()

	ev1, err := svc.Pipeline.SaveCapture(ctx, "https://blog.example.org/rss/", "", pipeline.HTTPCaptureMode, time.Hour, acquisition.Response{
		Body:    `<rss><channel><item><title>Introducing Search for Agents</title><link>https://blog.example.org/search-for-agents/</link></item></channel></rss>`,
		Receipt: acquisition.Receipt{URL: "https://blog.example.org/rss/", Status: 200, Headers: map[string]string{"content-type": "application/rss+xml"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	body2 := `<feed><entry><title>Streaming JSON</title><summary>Methods for streaming JSON quickly. ` +
		strings.Repeat("general documentation text without special terms. ", 15) +
		`First note: asynctimerchan was deprecated in release overview. ` +
		strings.Repeat("more intermediate runtime details filler prose here. ", 15) +
		`Second note: asynctimerchan is permanently removed in runtime section.</summary></entry></feed>`
	ev2, err := svc.Pipeline.SaveCapture(ctx, "https://docs.example.org/feed.atom", "", pipeline.HTTPCaptureMode, time.Hour, acquisition.Response{
		Body:    body2,
		Receipt: acquisition.Receipt{URL: "https://docs.example.org/feed.atom", Status: 200, Headers: map[string]string{"content-type": "application/atom+xml"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&pipeline.CaptureEvent{}).Where("capture_id IN ?", []string{ev1.CaptureID, ev2.CaptureID}).Update("source_id", "multi_feed_src").Error; err != nil {
		t.Fatal(err)
	}

	// 1. Multi-word query containing stopword "for" must NOT false-match unrelated ev2.
	hits, err := svc.CaptureEvidence(ctx, CaptureEvidenceInput{
		CaptureRefs: []string{ev1.CaptureID, ev2.CaptureID},
		Query:       "Introducing Search for Agents",
		Limit:       5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits.Hits) != 1 || hits.Hits[0].CaptureID != ev1.CaptureID {
		t.Fatalf("expected ONLY ev1 hit with zero stopword false positives from ev2, got %+v", hits.Hits)
	}

	// 2. Same capture with 2 non-overlapping occurrences returns BOTH hits when limit >= 2.
	multiHits, err := svc.CaptureEvidence(ctx, CaptureEvidenceInput{
		CaptureRefs: []string{ev2.CaptureID},
		Query:       "asynctimerchan",
		Limit:       5,
	})
	if err != nil || len(multiHits.Hits) != 2 {
		t.Fatalf("expected 2 non-overlapping hits in ev2 for asynctimerchan, got %d err=%v", len(multiHits.Hits), err)
	}

	// 3. Batch Queries verifies multiple phrases in one call with MatchedQuery labels.
	batchHits, err := svc.CaptureEvidence(ctx, CaptureEvidenceInput{
		CaptureRefs: []string{ev1.CaptureID, ev2.CaptureID},
		Queries:     []string{"Introducing Search for Agents", "permanently removed in runtime"},
		Limit:       5,
	})
	if err != nil || len(batchHits.Hits) != 2 {
		t.Fatalf("expected 2 batch evidence hits, got %+v err=%v", batchHits.Hits, err)
	}
	if batchHits.Hits[0].MatchedQuery != "Introducing Search for Agents" || batchHits.Hits[1].MatchedQuery != "permanently removed in runtime" {
		t.Fatalf("unexpected MatchedQuery labels: %+v", batchHits.Hits)
	}
}
