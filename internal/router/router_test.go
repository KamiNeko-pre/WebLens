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
	overlapSalary.Store(25)
	cfg := fetchgov.DefaultConfig()
	cfg.RespectRobots = false
	cfg.RequestsPerSec = 200
	cfg.Burst = 200
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &routerStubRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			u, _ := url.Parse(opts.URL)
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
}
