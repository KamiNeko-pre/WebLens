package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorelay/internal/mcpserver"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/testdb"
)

func TestV2HandlerGracefullyRejectsUnavailableService(t *testing.T) {
	prevDB := repository.DB
	repository.DB = nil
	t.Cleanup(func() { repository.DB = prevDB })

	gin.SetMode(gin.TestMode)
	h := V2Handler{}
	r := gin.New()
	r.GET("/api/v1/connectors", h.ListConnectors)
	r.GET("/api/v1/metrics/summary", h.MetricsSummary)
	r.GET("/api/v1/drift-events", h.ListDriftEvents)
	r.GET("/api/v1/sources/:id/export", h.ExportSource)
	r.GET("/api/v1/jobs/:id", h.GetJob)
	r.GET("/api/v1/jobs/:id/export", h.ExportJob)
	r.GET("/api/v1/evidence", h.ReadEvidence)
	r.GET("/api/v1/traces/:trace_id", h.GetTrace)

	for _, path := range []string{
		"/api/v1/connectors",
		"/api/v1/metrics/summary",
		"/api/v1/drift-events",
		"/api/v1/sources/demo/export",
		"/api/v1/jobs/1",
		"/api/v1/jobs/1/export",
		"/api/v1/evidence?ref=abc",
		"/api/v1/traces/trace_test_1234",
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s returned %d, want 503", path, w.Code)
		}
	}
}

func TestGetTraceAggregatesMCPAndCoalescedJobBreakdown(t *testing.T) {
	db := testdb.Open(t)
	if err := db.AutoMigrate(&taskmodel.CrawlTask{}, &taskmodel.TaskOutbox{}, &taskmodel.TaskEvent{}); err != nil {
		t.Fatal(err)
	}
	prevDB := repository.DB
	repository.DB = db
	t.Cleanup(func() { repository.DB = prevDB })

	created := time.Now().Add(-200 * time.Millisecond).UTC()
	published := created.Add(35 * time.Millisecond)
	started := published.Add(15 * time.Millisecond)
	finished := started.Add(80 * time.Millisecond)

	taskRow := taskmodel.CrawlTask{
		RequestKey: "trace-job-key",
		TraceID:    "4bf92f3577b34da6a3ce929d0e0e4736",
		SourceID:   "etcd_releases",
		URL:        "https://example.com",
		Status:     taskmodel.StatusSucceeded,
		HitType:    "http_api_reuse",
		LatencyMS:  80,
		StartedAt:  &started,
		FinishedAt: &finished,
	}
	if err := db.Create(&taskRow).Error; err != nil {
		t.Fatal(err)
	}
	ob := taskmodel.TaskOutbox{TaskID: taskRow.ID, CreatedAt: created, PublishedAt: &published, MessageID: "1-0"}
	if err := db.Create(&ob).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&taskmodel.TaskEvent{TaskID: taskRow.ID, TraceID: taskRow.TraceID, Stage: taskmodel.EventStageClaimed, Level: taskmodel.EventLevelInfo}).Error; err != nil {
		t.Fatal(err)
	}

	tracer := mcpserver.NewTraceStore(16)
	tracer.Record(mcpserver.MCPTraceEntry{
		TraceID:   "coalesced_caller_trace_99",
		Tool:      "gorelay_run_connector",
		SourceID:  "etcd_releases",
		JobID:     taskRow.ID,
		LatencyMS: 95,
	})

	gin.SetMode(gin.TestMode)
	h := V2Handler{Tracer: tracer}
	r := gin.New()
	r.GET("/api/v1/traces/:trace_id", h.GetTrace)

	// Query by coalesced caller's own trace_id -> still resolves shared JobID breakdown!
	req := httptest.NewRequest(http.MethodGet, "/api/v1/traces/coalesced_caller_trace_99", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d %s", w.Code, w.Body.String())
	}
	var body struct {
		TraceID  string                    `json:"trace_id"`
		MCPCalls []mcpserver.MCPTraceEntry `json:"mcp_calls"`
		Jobs     []traceJobBreakdown       `json:"jobs"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.MCPCalls) != 1 || len(body.Jobs) != 1 || body.Jobs[0].JobID != taskRow.ID {
		t.Fatalf("unexpected trace breakdown: %+v", body)
	}
	if body.Jobs[0].OutboxQueueMS == nil || *body.Jobs[0].OutboxQueueMS < 30 || body.Jobs[0].WorkerExecMS == nil || *body.Jobs[0].WorkerExecMS < 75 {
		t.Fatalf("expected outbox_queue_ms & worker_exec_ms, got %+v", body.Jobs[0])
	}
	if len(body.Jobs[0].Events) != 1 {
		t.Fatalf("expected 1 persisted task event, got %+v", body.Jobs[0].Events)
	}
}
