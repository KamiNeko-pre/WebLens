package router

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/connector"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/testdb"
)

type healthRequesterFunc func(context.Context, acquisition.RequestOptions) (acquisition.Response, error)

func (f healthRequesterFunc) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	return f(ctx, opts)
}
func (f healthRequesterFunc) Close() {}

type healthRendererFunc func(context.Context, fetchgov.RenderRequest) (fetchgov.RenderResult, error)

func (f healthRendererFunc) RenderAndSniff(ctx context.Context, req fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
	return f(ctx, req)
}
func (f healthRendererFunc) IsolatedBrowser() bool { return true }

func TestHealthzReadinessCanaryRouteAndV3UXCleanups(t *testing.T) {
	db := testdb.Open(t)
	t.Setenv("GORELAY_ADMIN_TOKEN", "admin-health")
	t.Setenv("GORELAY_CALLER_TOKENS_JSON", `{"ro-health":{"caller_id":"reader","allowed_profiles":[""],"read_only":true}}`)
	for _, migrate := range []func() error{
		func() error { return pipeline.Migrate(db) },
		func() error { return connector.Migrate(db) },
		func() error { return repository.MigrateTasks(db) },
	} {
		if err := migrate(); err != nil {
			t.Fatal(err)
		}
	}

	renderCalls := 0
	cfg := fetchgov.DefaultConfig()
	cfg.RespectRobots = false
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return healthRequesterFunc(func(_ context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
			if strings.Contains(req.URL, "/doc.pdf") {
				return acquisition.Response{
					Body:    "%PDF-1.7 binary",
					Receipt: acquisition.Receipt{URL: req.URL, Status: 200, Headers: map[string]string{"content-type": "application/pdf"}},
				}, nil
			}
			return acquisition.Response{
				Body:    `<html><body><div id="app"></div><script src="/bundle.js"></script><a href="/about">About</a></body></html>`,
				Receipt: acquisition.Receipt{URL: req.URL, Status: 200, Headers: map[string]string{"content-type": "text/html"}},
			}, nil
		}), nil
	}
	cfg.Renderer = healthRendererFunc(func(_ context.Context, req fetchgov.RenderRequest) (fetchgov.RenderResult, error) {
		renderCalls++
		return fetchgov.RenderResult{
			FinalURL: req.URL,
			HTML:     `<html><body><main>Rendered</main></body></html>`,
			NetworkAPIs: []acquisition.NetworkAPICapture{{
				Method:         "POST",
				URL:            "https://app.example.org/api/list",
				Status:         200,
				ContentType:    "application/json",
				ResponseSchema: map[string]string{"/data/items": "array(5)", "/data/items[].title": "string"},
				SampleRow:      map[string]any{"/title": "Engineer"},
			}},
		}, nil
	})
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := connector.NewService(db, client, store, connector.ServiceConfig{RespectRobots: false})
	if err != nil {
		t.Fatal(err)
	}

	// Seed a succeeded job for include_provenance CSV export check.
	pubSrc := connector.Connector{SourceID: "prov_src", Executor: connector.ExecutorHTTPAPI, ActiveVersion: 1}
	pubVer := connector.ConnectorVersion{
		SourceID:     "prov_src",
		Version:      1,
		OutputSchema: `{"fields":[{"name":"title","type":"string","required":true}]}`,
		SpecOrCode:   `{"url_template":"https://api.example.org/items"}`,
	}
	pubJob := taskmodel.CrawlTask{RequestKey: "prov-job", SourceID: "prov_src", ConnectorVersion: 1, Status: taskmodel.StatusSucceeded, HitsTracked: true}
	for _, m := range []any{&pubSrc, &pubVer, &pubJob} {
		if err := db.Create(m).Error; err != nil {
			t.Fatal(err)
		}
	}
	rec := pipeline.SourceRecord{
		SourceID:    "prov_src",
		EntityKey:   "k1",
		PayloadJSON: `{"title":"Spec"}`,
		SnapshotRef: "cap_prov_1",
		SourceURL:   "https://api.example.org/items/1",
		JobID:       pubJob.ID,
		FetchedAt:   time.Now().UTC(),
	}
	if err := db.Create(&rec).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&pipeline.JobRecordHit{JobID: pubJob.ID, RecordID: rec.ID, Seq: 1, SnapshotRef: "cap_prov_1"}).Error; err != nil {
		t.Fatal(err)
	}

	r := SetupRouter(svc)

	// 1. /livez and /healthz return real readiness payload.
	liveRec := httptest.NewRecorder()
	r.ServeHTTP(liveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if liveRec.Code != http.StatusOK {
		t.Fatalf("expected 200 from /livez, got %d", liveRec.Code)
	}
	healthRec := httptest.NewRecorder()
	r.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if healthRec.Code != http.StatusOK || !strings.Contains(healthRec.Body.String(), `"mysql":"ok"`) {
		t.Fatalf("expected 200 with mysql:ok from /healthz, got %d body=%s", healthRec.Code, healthRec.Body.String())
	}

	// 2. /api/v1/canary-runs enforces admin auth.
	roCanary := httptest.NewRecorder()
	reqRO := httptest.NewRequest(http.MethodGet, "/api/v1/canary-runs", nil)
	reqRO.Header.Set("Authorization", "Bearer ro-health")
	r.ServeHTTP(roCanary, reqRO)
	if roCanary.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin on /api/v1/canary-runs, got %d", roCanary.Code)
	}
	adminCanary := httptest.NewRecorder()
	reqAdmin := httptest.NewRequest(http.MethodGet, "/api/v1/canary-runs", nil)
	reqAdmin.Header.Set("Authorization", "Bearer admin-health")
	r.ServeHTTP(adminCanary, reqAdmin)
	if adminCanary.Code != http.StatusOK {
		t.Fatalf("expected 200 for admin on /api/v1/canary-runs, got %d", adminCanary.Code)
	}

	callMCP := func(token, name string, args map[string]any) *httptest.ResponseRecorder {
		payload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": name, "arguments": args},
		})
		req := httptest.NewRequest(http.MethodPost, "/mcp/v3", strings.NewReader(string(payload)))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	// 3. gorelay_fetch governance error populates actionable non-null recovery_steps.
	pdfRes := callMCP("admin-health", "gorelay_fetch", map[string]any{"url": "https://example.org/doc.pdf"})
	if !strings.Contains(pdfRes.Body.String(), "CONTENT_TYPE_REJECTED") || strings.Contains(pdfRes.Body.String(), `"recovery_steps":null`) || !strings.Contains(pdfRes.Body.String(), "HTML, JSON, RSS/Atom") {
		t.Fatalf("expected non-null actionable recovery_steps on PDF rejection, got %s", pdfRes.Body.String())
	}

	// 4. gorelay_probe honors explicit detect_api=false (does not force browser sniffing on non-SPA or skips extra sniffing when use_browser=never),
	//    and deduplicates xhr_candidates (no duplicate candidate_apis / network_captures bloat).
	probeRes := callMCP("admin-health", "gorelay_probe", map[string]any{"url": "https://app.example.org/page", "use_browser": "always"})
	bodyStr := probeRes.Body.String()
	if !strings.Contains(bodyStr, `"xhr_candidates"`) || strings.Contains(bodyStr, `"network_captures"`) || strings.Contains(bodyStr, `"candidate_apis"`) {
		t.Fatalf("expected deduplicated probe output with only xhr_candidates (no duplicate network_captures/candidate_apis), got %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"sample_row"`) {
		t.Fatalf("expected sample_row on xhr_candidates, got %s", bodyStr)
	}
	prevRenders := renderCalls
	_ = callMCP("admin-health", "gorelay_probe", map[string]any{"url": "https://app.example.org/static", "detect_api": false, "use_browser": "never"})
	if renderCalls != prevRenders {
		t.Fatalf("expected detect_api=false + use_browser=never not to trigger browser render")
	}

	// 5. gorelay_run_source with include_provenance=true produces signed CSV containing _capture_ref and _source_url.
	csvRes := callMCP("ro-health", "gorelay_run_source", map[string]any{
		"job_id":             pubJob.ID,
		"export_format":      "csv",
		"include_provenance": true,
	})
	var csvEnv struct {
		Result struct {
			StructuredContent struct {
				Data struct {
					ExportURL string `json:"export_url"`
				} `json:"data"`
			} `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal(csvRes.Body.Bytes(), &csvEnv); err != nil {
		t.Fatal(err)
	}
	exportURL := csvEnv.Result.StructuredContent.Data.ExportURL
	idx := strings.Index(exportURL, "/api/v1/")
	if idx < 0 {
		t.Fatalf("missing export URL in %s", csvRes.Body.String())
	}
	dlRec := httptest.NewRecorder()
	r.ServeHTTP(dlRec, httptest.NewRequest(http.MethodGet, exportURL[idx:], nil))
	if dlRec.Code != http.StatusOK || !strings.Contains(dlRec.Body.String(), "title,_capture_ref,_source_url") || !strings.Contains(dlRec.Body.String(), "cap_prov_1,https://api.example.org/items/1") {
		t.Fatalf("expected signed provenance CSV, got status=%d body=%q", dlRec.Code, dlRec.Body.String())
	}

	// 6. Closing DB flips /healthz from 200 to 503 degraded.
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	_ = sqlDB.Close()
	downRec := httptest.NewRecorder()
	r.ServeHTTP(downRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if downRec.Code != http.StatusServiceUnavailable || !strings.Contains(downRec.Body.String(), `"status":"degraded"`) {
		t.Fatalf("expected 503 degraded after DB close, got %d body=%s", downRec.Code, downRec.Body.String())
	}
}
