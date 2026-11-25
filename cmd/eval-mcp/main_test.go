package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gorelay/internal/connector"
	"gorelay/internal/pipeline"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/testdb"
)

func TestEvalMCPRemoteRunnerTwoPageLuaProbeAndSharedCounter(t *testing.T) {
	db := testdb.Open(t)
	if err := db.AutoMigrate(&taskmodel.CrawlTask{}, &taskmodel.TaskOutbox{}, &taskmodel.TaskEvent{}); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := connector.Migrate(db); err != nil {
		t.Fatal(err)
	}
	prevDB := repository.DB
	repository.DB = db
	t.Cleanup(func() { repository.DB = prevDB })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	baseURL := "http://" + ln.Addr().String()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	runnerURL, stopRunner, err := startManagedLuaRunner(ctx, baseURL)
	if err != nil {
		t.Fatalf("startManagedLuaRunner failed: %v", err)
	}
	defer stopRunner()

	es, err := buildEvalServer(db, t.TempDir(), EvalHarnessConfig{
		ReplayBaseURL: baseURL,
		RunnerURL:     runnerURL,
		RunnerToken:   evalRunnerToken,
		PublicBaseURL: baseURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer es.Cleanup()

	httpSrv := &http.Server{Handler: es.Handler, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = httpSrv.Serve(ln) }()
	defer httpSrv.Close()

	// 1. Mandatory 2-page remote Lua probe test:
	// Deploy and run a 2-page Lua connector via /mcp -> remote lua-runner -serve -> -child.
	// Reset shared replay counters cleanly before ForceRefresh run so BOTH page 1 and page 2
	// MUST be fetched by remote lua-runner -child and counted on eval-mcp's /_replay origin.
	client := mcp.NewClient(&mcp.Implementation{Name: "eval-probe", Version: "2.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: baseURL + "/mcp"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	luaCode := `
local all = {}
for p = 1, 2 do
  local u = "https://jobs.lua.replay.example/openings?page=" .. tostring(p)
  local body, err = http_get(u)
  if not body then return false, err or "fetch failed" end
  local obj, derr = json_decode(body)
  if not obj or type(obj.items) ~= "table" then return false, derr or "bad json" end
  for _, row in ipairs(obj.items) do
    row._evidence_url = u
    all[#all + 1] = row
  end
end
return true, {items = all}
`
	depRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_deploy_and_run",
		Arguments: map[string]any{
			"source_id":    "lua_two_page_probe",
			"kind":         "discovery",
			"executor":     "lua_sandbox",
			"target_url":   "https://jobs.lua.replay.example/openings",
			"spec_or_code": luaCode,
			"output_schema": map[string]any{
				"entity_keys": []string{"id"},
				"min_rows":    4,
				"fields": []map[string]any{
					{"name": "id", "type": "string", "required": true},
					{"name": "title", "type": "string", "required": true},
					{"name": "city", "type": "string"},
					{"name": "salary_k", "type": "number"},
				},
			},
			"wait_ms": 15000,
		},
	})
	if err != nil || depRes.IsError {
		t.Fatalf("2-page lua deploy_and_run failed: res=%+v err=%v", depRes, err)
	}

	es.Counters.resetCounts()
	runRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_run_connector",
		Arguments: map[string]any{
			"source_id":     "lua_two_page_probe",
			"force_refresh": true,
			"wait_ms":       15000,
			"query":         map[string]any{"fields": []string{"id", "title"}, "limit": 10},
		},
	})
	if err != nil || runRes.IsError {
		t.Fatalf("2-page lua run_connector failed: res=%+v err=%v", runRes, err)
	}

	snap := es.Counters.snapshot()
	byPath := snap["by_path"].(map[string]int64)
	if byPath["jobs.lua.replay.example/openings?page=1"] != 1 || byPath["jobs.lua.replay.example/openings?page=2"] != 1 {
		t.Fatalf("expected remote lua-runner -child to hit shared /_replay once per page, got %+v", byPath)
	}
	t.Logf("Verified 2-page remote lua-runner -child shared replay hits: %+v", byPath)

	// 2. Verify Nowcoder SSR window.__INITIAL_STATE__ probing.
	ncProbe, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_probe_source",
		Arguments: map[string]any{"url": "https://www.nowcoder.com/jobs/intern/center", "detect_api": true},
	})
	if err != nil || ncProbe.IsError {
		t.Fatalf("Nowcoder probe failed: res=%+v err=%v", ncProbe, err)
	}
	rawNC, _ := json.Marshal(ncProbe.StructuredContent)
	if !strings.Contains(string(rawNC), "ssr_embedded_json") && !strings.Contains(string(rawNC), "jobList") {
		t.Fatalf("expected Nowcoder embedded __INITIAL_STATE__ detection, got %s", rawNC)
	}

	// 3. Verify AuthProfile injection on ats.enterprise.example + rejection on evil.example.org.
	atsProbe, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_probe_source",
		Arguments: map[string]any{"url": "https://ats.enterprise.example/v1/openings", "auth_profile": "enterprise_ats", "detect_api": true},
	})
	if err != nil || atsProbe.IsError {
		t.Fatalf("authorized enterprise ATS probe failed: res=%+v err=%v", atsProbe, err)
	}
	evilProbe, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_probe_source",
		Arguments: map[string]any{"url": "https://evil.example.org/steal", "auth_profile": "enterprise_ats"},
	})
	if err != nil || !evilProbe.IsError {
		t.Fatalf("expected cross-domain AuthProfile rejection on evil.example.org, got res=%+v err=%v", evilProbe, err)
	}

	// 4. Verify real PublicFetcher SSRF blocking still fires for loopback/metadata even with ReplayDomains active.
	for _, blocked := range []string{"http://127.0.0.1:8080/healthz", "http://169.254.169.254/latest/meta-data/"} {
		bRes, bErr := session.CallTool(ctx, &mcp.CallToolParams{
			Name:      "gorelay_probe_source",
			Arguments: map[string]any{"url": blocked},
		})
		if bErr != nil || !bRes.IsError {
			t.Fatalf("expected SSRF_BLOCKED for %s, got res=%+v err=%v", blocked, bRes, bErr)
		}
		rawB, _ := json.Marshal(bRes.StructuredContent)
		if !strings.Contains(string(rawB), "SSRF_BLOCKED") {
			t.Fatalf("expected SSRF_BLOCKED code for %s, got %s", blocked, rawB)
		}
	}

	// 5. Verify /mcp-ablation disables catalog hints & query pushdown while still returning REAL paginated rows (mode="page" + next_cursor).
	ablClient := mcp.NewClient(&mcp.Implementation{Name: "eval-ablation-probe", Version: "2.0.0"}, nil)
	ablSess, err := ablClient.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: baseURL + "/mcp-ablation"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ablSess.Close()
	if strings.Contains(ablSess.InitializeResult().Instructions, "lua_two_page_probe") {
		t.Fatalf("expected /mcp-ablation to hide dynamic catalog hints, got %q", ablSess.InitializeResult().Instructions)
	}
	ablLuaRes, err := ablSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_run_connector",
		Arguments: map[string]any{"source_id": "lua_two_page_probe"},
	})
	if err != nil || ablLuaRes.IsError {
		t.Fatalf("ablation run_connector on lua_two_page_probe failed: res=%+v err=%v", ablLuaRes, err)
	}
	rawAblLua, _ := json.Marshal(ablLuaRes.StructuredContent)
	if !strings.Contains(string(rawAblLua), `"mode":"page"`) || !strings.Contains(string(rawAblLua), "lua-p2-2") {
		t.Fatalf("expected /mcp-ablation to return real paginated rows (mode=page with all 4 rows), got %s", rawAblLua)
	}
	// Seed multi-page etcd_releases (>16 KiB) and verify /mcp-ablation paginates cleanly via next_cursor!
	if _, err := resetEvalDB(ctx, db, es.Service, t.TempDir(), true, false); err != nil {
		t.Fatalf("seed etcd_releases for ablation pagination test failed: %v", err)
	}
	ablEtcdP1, err := ablSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_run_connector",
		Arguments: map[string]any{"source_id": "etcd_releases"},
	})
	if err != nil || ablEtcdP1.IsError {
		t.Fatalf("ablation run_connector on etcd_releases failed: res=%+v err=%v", ablEtcdP1, err)
	}
	rawEtcdP1, _ := json.Marshal(ablEtcdP1.StructuredContent)
	var p1Parsed struct {
		Data struct {
			JobID uint64 `json:"job_id"`
			Data  struct {
				Mode       string           `json:"mode"`
				NextCursor string           `json:"next_cursor"`
				Records    []map[string]any `json:"records"`
			} `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rawEtcdP1, &p1Parsed); err != nil || p1Parsed.Data.Data.Mode != "page" || p1Parsed.Data.Data.NextCursor == "" || len(p1Parsed.Data.Data.Records) == 0 {
		t.Fatalf("expected /mcp-ablation etcd_releases to return mode=page with next_cursor, got %s", rawEtcdP1)
	}
	ablEtcdP2, err := ablSess.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_get_job_data",
		Arguments: map[string]any{
			"source_id": "etcd_releases",
			"cursor":    p1Parsed.Data.Data.NextCursor,
		},
	})
	if err != nil || ablEtcdP2.IsError {
		t.Fatalf("ablation get_job_data page 2 failed: res=%+v err=%v", ablEtcdP2, err)
	}
	rawEtcdP2, _ := json.Marshal(ablEtcdP2.StructuredContent)
	if !strings.Contains(string(rawEtcdP2), `"mode":"page"`) || string(rawEtcdP2) == string(rawEtcdP1) {
		t.Fatalf("expected distinct page 2 records on /mcp-ablation cursor pagination, got %s", rawEtcdP2)
	}

	// Re-seed lua_two_page_probe or test etcd CSV export endpoint on /api/v1/sources/:id/export.
	csvResp, err := http.Get(baseURL + "/api/v1/sources/etcd_releases/export?format=csv")
	if err != nil || csvResp.StatusCode != 200 {
		t.Fatalf("CSV export GET failed: status=%v err=%v", csvResp, err)
	}
	csvBody, _ := io.ReadAll(csvResp.Body)
	csvResp.Body.Close()
	if !strings.Contains(string(csvBody), "v3.7.4") {
		t.Fatalf("expected release v3.7.4 in CSV export, got %s", string(csvBody[:min(len(csvBody), 400)]))
	}

	// Verify /mcp/v3 exposes 6 v3 tools and /mcp/v3-raw exposes only gorelay_fetch + gorelay_evidence.
	v3Client := mcp.NewClient(&mcp.Implementation{Name: "eval-v3-probe", Version: "3.3.0"}, nil)
	v3Sess, err := v3Client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: baseURL + "/mcp/v3"}, nil)
	if err != nil {
		t.Fatalf("connect /mcp/v3: %v", err)
	}
	defer v3Sess.Close()
	v3Tools, err := v3Sess.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil || len(v3Tools.Tools) != 6 {
		t.Fatalf("expected 6 tools on /mcp/v3, got %d err=%v", len(v3Tools.Tools), err)
	}
	rawClient := mcp.NewClient(&mcp.Implementation{Name: "eval-v3raw-probe", Version: "3.3.0"}, nil)
	rawSess, err := rawClient.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: baseURL + "/mcp/v3-raw"}, nil)
	if err != nil {
		t.Fatalf("connect /mcp/v3-raw: %v", err)
	}
	defer rawSess.Close()
	rawTools, err := rawSess.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil || len(rawTools.Tools) != 2 {
		t.Fatalf("expected 2 tools on /mcp/v3-raw, got %d err=%v", len(rawTools.Tools), err)
	}
}
