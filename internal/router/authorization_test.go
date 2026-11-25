package router

import (
	"context"
	"encoding/json"
	"fmt"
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

func TestCallerProfileAuthorizationAcrossMCPAndHTTP(t *testing.T) {
	db := testdb.Open(t)
	ctx := t.Context()
	t.Setenv("GORELAY_ADMIN_TOKEN", "test-admin")
	t.Setenv("GORELAY_CALLER_TOKENS_JSON", `{"anonymous-fixture":{"caller_id":"limited","allowed_profiles":[""]},"company-fixture":{"caller_id":"company","allowed_profiles":["","corp_jira"]}}`)
	for _, migrate := range []func() error{
		func() error { return pipeline.Migrate(db) },
		func() error { return connector.Migrate(db) },
		func() error { return repository.MigrateTasks(db) },
	} {
		if err := migrate(); err != nil {
			t.Fatal(err)
		}
	}
	cfg := fetchgov.DefaultConfig()
	cfg.AuthProfiles = map[string]fetchgov.AuthProfile{
		"corp_jira": {AllowedHosts: []string{"jira.example.org"}, HeaderName: "Authorization", Secret: "fixture-only"},
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store := pipeline.NewStore(db, t.TempDir())
	service, err := connector.NewService(db, client, store, connector.ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	capture, err := store.SaveCapture(ctx, "https://jira.example.org/", "corp_jira", pipeline.HTTPCaptureMode, time.Hour, acquisition.Response{Body: "private archived evidence"})
	if err != nil {
		t.Fatal(err)
	}
	source := connector.Connector{SourceID: "company", Executor: connector.ExecutorHTTPAPI, ActiveVersion: 2}
	versions := []connector.ConnectorVersion{
		{SourceID: source.SourceID, Version: 1, AuthProfileRef: "corp_jira"},
		{SourceID: source.SourceID, Version: 2},
	}
	job := taskmodel.CrawlTask{RequestKey: "company-job", SourceID: source.SourceID, ConnectorVersion: 1, Status: taskmodel.StatusSucceeded, HitsTracked: true}
	for _, record := range []any{&source, &versions, &job} {
		if err := db.Create(record).Error; err != nil {
			t.Fatal(err)
		}
	}

	r := SetupRouter(service)
	request := func(token, path, body string) *httptest.ResponseRecorder {
		method := http.MethodGet
		if body != "" {
			method = http.MethodPost
		}
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		res := httptest.NewRecorder()
		r.ServeHTTP(res, req)
		return res
	}
	for _, path := range []string{
		fmt.Sprintf("/api/v1/jobs/%d", job.ID), fmt.Sprintf("/api/v1/jobs/%d/export", job.ID),
		"/api/v1/sources/company/export", "/api/v1/evidence?ref=" + capture.CaptureID,
	} {
		if res := request("anonymous-fixture", path, ""); res.Code != http.StatusForbidden {
			t.Fatalf("%s returned %d instead of 403: %s", path, res.Code, res.Body)
		}
	}
	if res := request("company-fixture", "/api/v1/evidence?auth_profile=corp_jira&ref="+capture.CaptureID, ""); res.Code != http.StatusOK ||
		!strings.Contains(res.Body.String(), "private archived evidence") {
		t.Fatalf("allowed evidence returned %d: %s", res.Code, res.Body)
	}
	for _, name := range []string{"gorelay_fetch", "gorelay_probe", "gorelay_evidence", "gorelay_status", "gorelay_run_source", "gorelay_deploy"} {
		args := map[string]any{"url": "https://jira.example.org/", "auth_profile": "corp_jira"}
		switch name {
		case "gorelay_status", "gorelay_run_source":
			args = map[string]any{"job_id": job.ID}
		case "gorelay_evidence":
			args = map[string]any{"capture_refs": []string{capture.CaptureID}, "auth_profile": "corp_jira"}
		case "gorelay_deploy":
			args = map[string]any{"source_id": "company", "executor": "lua_sandbox", "target_url": "https://jira.example.org/",
				"lua_code": "return true, {items={}}", "auth_profile": "corp_jira"}
		}
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, raw)
		if res := request("anonymous-fixture", "/mcp/v3", body); !strings.Contains(res.Body.String(), "FORBIDDEN") {
			t.Fatalf("%s returned %d without FORBIDDEN: %s", name, res.Code, res.Body)
		}
	}
	list := request("anonymous-fixture", "/api/v1/connectors", "")
	if list.Code != http.StatusOK || strings.Contains(list.Body.String(), "company") {
		t.Fatalf("catalog exposed a source with inaccessible history: %s", list.Body)
	}
}

func TestSignedExportTicketReadOnlyRoleAndFetchAnnotation(t *testing.T) {
	db := testdb.Open(t)
	ctx := t.Context()
	t.Setenv("GORELAY_ADMIN_TOKEN", "test-admin")
	t.Setenv("GORELAY_CALLER_TOKENS_JSON", `{"reader-fixture":{"caller_id":"analyst","allowed_profiles":[""],"read_only":true}}`)
	for _, migrate := range []func() error{
		func() error { return pipeline.Migrate(db) },
		func() error { return connector.Migrate(db) },
		func() error { return repository.MigrateTasks(db) },
	} {
		if err := migrate(); err != nil {
			t.Fatal(err)
		}
	}
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &routerStubRequester{fn: func(_ context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
			if strings.HasSuffix(req.URL, "/robots.txt") {
				return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
			}
			return acquisition.Response{
				Body:    `<html><body><main><a href="/docs">Docs</a></main></body></html>`,
				Receipt: acquisition.Receipt{URL: req.URL, Status: 200, Headers: map[string]string{"content-type": "text/html"}},
			}, nil
		}}, nil
	}
	client, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store := pipeline.NewStore(db, t.TempDir())
	service, err := connector.NewService(db, client, store, connector.ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	pubSrc := connector.Connector{SourceID: "public_items", Executor: connector.ExecutorHTTPAPI, ActiveVersion: 1}
	pubVer := connector.ConnectorVersion{
		SourceID:     "public_items",
		Version:      1,
		OutputSchema: `{"fields":[{"name":"title","type":"string","required":true}]}`,
		SpecOrCode:   `{"url_template":"https://api.example.org/items","method":"GET"}`,
	}
	pubJob := taskmodel.CrawlTask{RequestKey: "public-job", SourceID: "public_items", ConnectorVersion: 1, Status: taskmodel.StatusSucceeded, HitsTracked: true}
	for _, record := range []any{&pubSrc, &pubVer, &pubJob} {
		if err := db.Create(record).Error; err != nil {
			t.Fatal(err)
		}
	}
	rec := pipeline.SourceRecord{SourceID: "public_items", EntityKey: "1", PayloadJSON: `{"title":"Hello"}`, SnapshotRef: "cap_pub1", JobID: pubJob.ID, FetchedAt: time.Now().UTC()}
	if err := db.Create(&rec).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&pipeline.JobRecordHit{JobID: pubJob.ID, RecordID: rec.ID, Seq: 1, SnapshotRef: "cap_pub1"}).Error; err != nil {
		t.Fatal(err)
	}
	_ = ctx

	r := SetupRouter(service)
	callMCP := func(token, method string, params any) *httptest.ResponseRecorder {
		payload, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		req := httptest.NewRequest(http.MethodPost, "/mcp/v3", strings.NewReader(string(payload)))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		res := httptest.NewRecorder()
		r.ServeHTTP(res, req)
		return res
	}

	// 1. Verify gorelay_fetch exposes readOnlyHint=true in tools/list.
	toolsRes := callMCP("reader-fixture", "tools/list", map[string]any{})
	var listEnv struct {
		Result struct {
			Tools []struct {
				Name        string `json:"name"`
				Annotations struct {
					ReadOnlyHint bool `json:"readOnlyHint"`
				} `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(toolsRes.Body.Bytes(), &listEnv); err != nil {
		t.Fatal(err)
	}
	foundFetch := false
	for _, tl := range listEnv.Result.Tools {
		if tl.Name == "gorelay_fetch" {
			foundFetch = true
			if !tl.Annotations.ReadOnlyHint {
				t.Fatal("expected gorelay_fetch to expose readOnlyHint=true")
			}
		}
	}
	if !foundFetch {
		t.Fatal("gorelay_fetch missing from tools/list")
	}

	// 2. Read-only caller CAN read existing jobs + mint signed CSV download ticket.
	csvRes := callMCP("reader-fixture", "tools/call", map[string]any{
		"name":      "gorelay_run_source",
		"arguments": map[string]any{"job_id": pubJob.ID, "export_format": "csv"},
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
	if exportURL == "" || !strings.Contains(exportURL, "ticket=") {
		t.Fatalf("expected signed export_url with ticket param, got %q (body=%s)", exportURL, csvRes.Body.String())
	}

	// Direct browser GET without Authorization header MUST succeed with 200 OK.
	idx := strings.Index(exportURL, "/api/v1/")
	pathAndQuery := exportURL[idx:]
	dlReq := httptest.NewRequest(http.MethodGet, pathAndQuery, nil)
	dlRec := httptest.NewRecorder()
	r.ServeHTTP(dlRec, dlReq)
	if dlRec.Code != http.StatusOK || !strings.Contains(dlRec.Body.String(), "title\nHello\n") {
		t.Fatalf("signed CSV direct browser download failed: status=%d body=%q", dlRec.Code, dlRec.Body.String())
	}

	// Stripping or tampering with ticket MUST return 401 Unauthorized.
	unsignedPath := strings.Split(pathAndQuery, "&ticket=")[0]
	unauthRec := httptest.NewRecorder()
	r.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, unsignedPath, nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unsigned export URL without Bearer header must return 401, got %d", unauthRec.Code)
	}
	tamperedRec := httptest.NewRecorder()
	r.ServeHTTP(tamperedRec, httptest.NewRequest(http.MethodGet, pathAndQuery+"x", nil))
	if tamperedRec.Code != http.StatusUnauthorized {
		t.Fatalf("tampered export ticket must return 401, got %d", tamperedRec.Code)
	}

	// 3. Read-only caller MUST be blocked from gorelay_deploy and triggering new source runs.
	depRes := callMCP("reader-fixture", "tools/call", map[string]any{
		"name": "gorelay_deploy",
		"arguments": map[string]any{
			"source_id": "new_src", "executor": "http_api",
			"api_spec":      map[string]any{"url_template": "https://api.example.org/items"},
			"output_schema": map[string]any{"fields": []map[string]any{{"name": "title", "type": "string"}}},
		},
	})
	if !strings.Contains(depRes.Body.String(), "FORBIDDEN") {
		t.Fatalf("expected read_only token to be denied gorelay_deploy, got: %s", depRes.Body.String())
	}
	runRes := callMCP("reader-fixture", "tools/call", map[string]any{
		"name":      "gorelay_run_source",
		"arguments": map[string]any{"source_id": "public_items"},
	})
	if !strings.Contains(runRes.Body.String(), "FORBIDDEN") {
		t.Fatalf("expected read_only token to be denied triggering new source run, got: %s", runRes.Body.String())
	}
}
