package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gorelay/internal/acquisition"
	"gorelay/internal/connector"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/testdb"
)

func TestLegacySingularTaskRouteIsNotRegistered(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := SetupRouter()
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/v1/task"},
		{http.MethodPost, "/api/v1/tasks"},
		{http.MethodGet, "/api/v1/tasks"},
		{http.MethodGet, "/api/v1/agent/runs"},
	} {
		request := httptest.NewRequest(tc.method, tc.path, nil)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if response.Code != http.StatusNotFound {
			t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, response.Code, http.StatusNotFound)
		}
	}
}

func TestHealthzAndAuthGate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("GORELAY_ADMIN_TOKEN", "test-secret")
	r := SetupRouter()

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	out := httptest.NewRecorder()
	r.ServeHTTP(out, req)
	if out.Code != http.StatusOK {
		t.Fatalf("/healthz returned %d want 200", out.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/connectors", nil)
	out = httptest.NewRecorder()
	r.ServeHTTP(out, req)
	if out.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d", out.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/sources/demo/export?format=csv", nil)
	out = httptest.NewRecorder()
	r.ServeHTTP(out, req)
	if out.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on export without bearer token, got %d", out.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/traces", nil)
	out = httptest.NewRecorder()
	r.ServeHTTP(out, req)
	if out.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on traces without bearer token, got %d", out.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/traces/trace_test_1234", nil)
	out = httptest.NewRecorder()
	r.ServeHTTP(out, req)
	if out.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on trace detail without bearer token, got %d", out.Code)
	}
}

type routerStubRequester struct {
	fn func(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error)
}

func (r *routerStubRequester) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	return r.fn(ctx, opts)
}
func (r *routerStubRequester) Close() {}

func TestMCPEndToEndParameterizedCSVVersionHistoryDB(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("GORELAY_ADMIN_TOKEN", "")
	t.Setenv("GORELAY_PUBLIC_BASE_URL", "")

	db := testdb.Open(t)
	if err := repository.AutoMigrate(db, &taskmodel.CrawlTask{}, &taskmodel.TaskOutbox{}, &taskmodel.TaskEvent{}); err != nil {
		t.Fatal(err)
	}
	if err := connector.Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	prevDB := repository.DB
	repository.DB = db
	t.Cleanup(func() {
		repository.FlushTaskEvents()
		repository.DB = prevDB
	})

	var overlapSalary atomic.Int32
	var luaFetches atomic.Int32
	longTitle := "Go Engineer " + strings.Repeat("distributed systems ", 16) + "on call"
	const testProfileSecret = "v3-connector-profile-fixture"
	overlapSalary.Store(25)
	cfg := fetchgov.DefaultConfig()
	cfg.RespectRobots = false
	cfg.RequestsPerSec = 200
	cfg.Burst = 200
	cfg.AuthProfiles = map[string]fetchgov.AuthProfile{
		"company": {AllowedHosts: []string{"jobs.example.com"}, HeaderName: "X-Api-Key", Secret: testProfileSecret},
	}
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &routerStubRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			u, _ := url.Parse(opts.URL)
			if u.Path == "/demo-lua" {
				if opts.Headers["X-Api-Key"] != testProfileSecret || !opts.Stateless {
					return acquisition.Response{}, errors.New("connector did not use its bound auth profile")
				}
				luaFetches.Add(1)
				body := `<html><main><div class="title">` + longTitle + `</div><div class="team">=Infra</div><div class="title">Python Intern</div><div class="team">Python</div><div class="title">Go Developer</div><div class="team">=Infra</div></main></html>`
				if u.Query().Get("page") == "2" {
					body = `<html><main><div class="title">Ruby Intern</div><div class="team">Ruby</div></main></html>`
				}
				return acquisition.Response{
					Body:    body,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "text/html"}},
				}, nil
			}
			sal := fmt.Sprintf("%dk", overlapSalary.Load())
			switch u.Query().Get("query") {
			case "Go":
				return acquisition.Response{
					Body:    fmt.Sprintf(`{"jobs":[{"id":"j-go","title":"Go Intern","salary":"20k"},{"id":"j-shared","title":"Shared Infra","salary":%q}]}`, sal),
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			case "AI":
				return acquisition.Response{
					Body:    fmt.Sprintf(`{"jobs":[{"id":"j-shared","title":"Shared Infra","salary":%q},{"id":"j-ai","title":"AI Intern","salary":"32k"}]}`, sal),
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			default:
				return acquisition.Response{
					Body:    `{"jobs":[]}`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			}
		}}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	snapDir := t.TempDir()
	svc, err := connector.NewService(db, gov, pipeline.NewStore(db, snapDir), connector.ServiceConfig{SnapshotDir: snapDir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		svc.WaitTelemetry()
		svc.Pipeline.WaitSnapshots()
		gov.Close()
	})
	svc.InlineExec = func(ctx context.Context, taskID uint64) error {
		tRow, err := repository.GetCrawlTask(ctx, taskID)
		if err != nil {
			return err
		}
		tok, err := repository.ClaimCrawlTask(ctx, tRow, 30*time.Second, false)
		if err != nil {
			return err
		}
		tRow.RunToken = tok
		tRow.Status = taskmodel.StatusRunning
		persist, runErr := svc.ExecuteConnectorTask(ctx, tRow)
		st := taskmodel.StatusSucceeded
		fcode, lerr := "", ""
		if runErr != nil {
			st = taskmodel.StatusFailed
			lerr = runErr.Error()
			if errors.Is(runErr, pipeline.ErrSilentDrift) {
				fcode = "silent_drift"
			}
		}
		return repository.CompleteCrawlTask(ctx, tRow.ID, st, fcode, lerr, time.Now(), tok, persist)
	}

	ts := httptest.NewServer(SetupRouter(svc))
	defer ts.Close()

	ctx := t.Context()
	client := mcp.NewClient(&mcp.Implementation{Name: "e2e-csv", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: ts.URL + "/mcp"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	// 1. Deploy discovery search via /mcp with query="Go"
	resGoRaw, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_deploy_and_run",
		Arguments: map[string]any{
			"source_id": "jobs_vertical",
			"kind":      "discovery",
			"executor":  "http_api",
			"api_spec": map[string]any{
				"url_template":  "https://jobs.example.com/search?query={query}",
				"items_path":    "/jobs",
				"field_mapping": map[string]any{"id": "/id", "title": "/title", "salary": "/salary"},
				"pagination":    "none",
			},
			"input_schema": map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"query": map[string]any{"type": "string"}},
				"required":             []string{"query"},
				"additionalProperties": false,
			},
			"output_schema": map[string]any{
				"entity_keys": []string{"id"},
				"fields": []map[string]any{
					{"name": "id", "type": "string", "required": true},
					{"name": "title", "type": "string", "required": true},
					{"name": "salary", "type": "string", "required": true},
				},
			},
			"params":  map[string]any{"query": "Go"},
			"wait_ms": 2000,
		},
	})
	if err != nil || resGoRaw.IsError {
		t.Fatalf("MCP Go search failed: res=%+v err=%v", resGoRaw, err)
	}
	bGo, _ := json.Marshal(resGoRaw.StructuredContent)
	var goEnv struct {
		Data struct {
			Data struct {
				ExportURLs map[string]string `json:"export_urls"`
			} `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(bGo, &goEnv); err != nil || !strings.Contains(goEnv.Data.Data.ExportURLs["csv"], "/api/v1/jobs/") {
		t.Fatalf("missing job-scoped export URL in MCP receipt: %s", bGo)
	}
	goCSVURL := goEnv.Data.Data.ExportURLs["csv"]

	// 2. Run query="AI" via /mcp (overlapping j-shared)
	resAIRaw, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_run_connector",
		Arguments: map[string]any{
			"source_id": "jobs_vertical",
			"params":    map[string]any{"query": "AI"},
			"wait_ms":   2000,
		},
	})
	if err != nil || resAIRaw.IsError {
		t.Fatalf("MCP AI search failed: res=%+v err=%v", resAIRaw, err)
	}

	// 3. Update overlapping job salary 25k -> 40k via forced refresh of query="AI"
	overlapSalary.Store(40)
	resUpdRaw, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_run_connector",
		Arguments: map[string]any{
			"source_id":     "jobs_vertical",
			"params":        map[string]any{"query": "AI"},
			"force_refresh": true,
			"wait_ms":       2000,
		},
	})
	if err != nil || resUpdRaw.IsError {
		t.Fatalf("MCP AI refresh failed: res=%+v err=%v", resUpdRaw, err)
	}

	// 4. Download CSV from FIRST MCP receipt's URL -> MUST keep Go's original set [j-go, j-shared] and original 25k version!
	httpResp, err := http.Get(goCSVURL)
	if err != nil {
		t.Fatalf("HTTP GET historical CSV %s failed: %v", goCSVURL, err)
	}
	defer httpResp.Body.Close()
	csvBytes, _ := io.ReadAll(httpResp.Body)
	csvBody := string(csvBytes)
	if httpResp.StatusCode != http.StatusOK || !strings.Contains(csvBody, "j-go") || !strings.Contains(csvBody, "j-shared") || !strings.Contains(csvBody, "25k") || strings.Contains(csvBody, "40k") || strings.Contains(csvBody, "j-ai") {
		t.Fatalf("downloaded CSV from first MCP receipt failed historical/param isolation:\nstatus=%d body=\n%s", httpResp.StatusCode, csvBody)
	}

	t.Run("v3 probe trial and async view", func(t *testing.T) {
		call := func(name string, args map[string]any, out any) {
			t.Helper()
			reply, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
			if err != nil || reply.IsError {
				t.Fatalf("%s: %+v, %v", name, reply, err)
			}
			raw, _ := json.Marshal(reply.StructuredContent)
			var env struct {
				Data json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(env.Data, out); err != nil {
				t.Fatalf("unmarshal %s: %v (%s)", name, err, raw)
			}
		}
		const sourceID = "v3_lua_jobs"
		const target = "https://jobs.example.com/demo-lua"
		var probe struct {
			Ref string `json:"probe_ref"`
		}
		call("gorelay_probe", map[string]any{"url": target, "auth_profile": "company"}, &probe)
		if probe.Ref == "" {
			t.Fatal("probe_ref missing")
		}
		draft := map[string]any{
			"source_id": sourceID, "executor": "lua_sandbox", "target_url": target, "probe_ref": probe.Ref,
			"auth_profile": "company",
			"lua_code": `local function parse(body)
  local titles = html_find_all(body, ".title")
  local teams = html_find_all(body, ".team")
  local rows = {}
  for i, title in ipairs(titles) do rows[i] = {title=title, team=teams[i]} end
  return rows
end
if not checkpoint.get() then
  checkpoint.save({page=2}, parse(SOURCE_RESPONSE.body))
end
local page2 = http_request({url=TARGET_URL .. "?page=2"})
checkpoint.save(nil, parse(page2.body))
return true, {items={}}`,
			"output_schema": map[string]any{
				"fields": []map[string]any{
					{"name": "title", "type": "string", "required": true},
					{"name": "team", "type": "string", "required": true},
				},
				"entity_keys": []string{"title"},
				"min_rows":    4,
			},
		}
		var dry struct {
			DryRun bool             `json:"dry_run"`
			Rows   []map[string]any `json:"sample_rows"`
		}
		call("gorelay_deploy", draft, &dry)
		var catalog connector.ListSourcesPage
		call("gorelay_status", map[string]any{"source_id": sourceID}, &catalog)
		if !dry.DryRun || len(dry.Rows) != 3 || catalog.Total != 0 {
			t.Fatalf("dry run changed the catalog or did not return the probe sample: dry=%+v catalog=%+v", dry, catalog)
		}
		draft["dry_run"] = false
		draft["wait_seconds"] = 0
		runInline := svc.InlineExec
		svc.InlineExec = nil
		var published connector.ExecutionResponse
		call("gorelay_deploy", draft, &published)
		if published.Version != 1 || published.JobID == 0 || published.RecordsSaved != 3 || luaFetches.Load() != 1 {
			t.Fatalf("publish did not promote trial results without another fetch: %+v, upstream=%d", published, luaFetches.Load())
		}
		if err := runInline(ctx, published.JobID); err != nil {
			t.Fatal(err)
		}
		var resumed connector.JobProgress
		call("gorelay_status", map[string]any{"job_id": published.JobID}, &resumed)
		if resumed.Status != taskmodel.StatusSucceeded || resumed.RecordsSaved != 4 || luaFetches.Load() != 2 {
			t.Fatalf("publish did not resume from page 2: %+v upstream=%d", resumed, luaFetches.Load())
		}
		var queued connector.JobProgress
		call("gorelay_run_source", map[string]any{"source_id": sourceID, "refresh": true, "wait_seconds": 0}, &queued)
		svc.InlineExec = runInline
		if queued.Status != taskmodel.StatusRunning || queued.JobID == 0 || queued.JobID == published.JobID {
			t.Fatalf("async call did not return a job to poll: %+v", queued)
		}
		if err := runInline(ctx, queued.JobID); err != nil {
			t.Fatal(err)
		}
		var progress connector.JobProgress
		call("gorelay_status", map[string]any{"job_id": queued.JobID, "wait_seconds": 1}, &progress)
		if progress.Status != taskmodel.StatusSucceeded || progress.ResultTool != "gorelay_run_source" || progress.RecordsSaved != 4 {
			t.Fatalf("job did not advertise its completed result: %+v", progress)
		}
		var projected struct {
			Records []map[string]any `json:"records"`
		}
		query := map[string]any{
			"job_id": queued.JobID, "fields": []string{"title"},
			"filter": []map[string]any{{"field": "title", "op": "contains", "value": "Go Engineer"}},
		}
		call("gorelay_run_source", query, &projected)
		if len(projected.Records) != 1 || !strings.Contains(fmt.Sprint(projected.Records[0]["title"]), "...(truncated;") {
			t.Fatalf("default view did not bound the long field: %+v", projected.Records)
		}
		query["max_field_chars"] = 512
		call("gorelay_run_source", query, &projected)
		if len(projected.Records) != 1 || projected.Records[0]["title"] != longTitle {
			t.Fatalf("wider view did not recover the saved field: %+v", projected.Records)
		}
		var view struct {
			ExportURL string           `json:"export_url"`
			RowCount  int              `json:"row_count"`
			Preview   []map[string]any `json:"preview"`
			Captures  []string         `json:"capture_refs"`
		}
		call("gorelay_run_source", map[string]any{
			"job_id": queued.JobID, "filter": []map[string]any{{"field": "title", "op": "icontains", "value": "Go"}},
			"group_by": "team", "order_by": "count desc", "export_format": "csv",
		}, &view)
		if view.RowCount != 1 || len(view.Preview) != 1 || view.Preview[0]["count"] != float64(2) {
			t.Fatalf("unexpected CSV preview: %+v", view)
		}
		var proof connector.CaptureEvidenceOutput
		call("gorelay_evidence", map[string]any{"capture_refs": view.Captures, "auth_profile": "company", "query": "Go Engineer"}, &proof)
		if len(proof.Hits) != 1 || proof.Hits[0].JobID != queued.JobID || proof.Hits[0].SourceID != sourceID {
			t.Fatalf("result did not link to its authenticated job capture: %+v", proof)
		}
		download, err := http.Get(view.ExportURL)
		if err != nil {
			t.Fatal(err)
		}
		defer download.Body.Close()
		raw, err := io.ReadAll(download.Body)
		if err != nil || download.StatusCode != http.StatusOK || string(raw) != "team,count\n'=Infra,2\n" {
			t.Fatalf("download did not match the requested view: status=%d body=%q err=%v", download.StatusCode, raw, err)
		}
	})
}
