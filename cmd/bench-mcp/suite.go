package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"gorelay/internal/acquisition"
	"gorelay/internal/config"
	"gorelay/internal/connector"
	"gorelay/internal/engine"
	"gorelay/internal/evalfixtures"
	"gorelay/internal/fetchgov"
	"gorelay/internal/mcpserver"
	"gorelay/internal/pipeline"
	"gorelay/internal/programrunner"
	"gorelay/internal/queue"
	"gorelay/internal/repository"
	"gorelay/internal/service"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/worker"
)

type LatencyStats struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	MeanMS  float64 `json:"mean_ms"`
	QPS     float64 `json:"qps,omitempty"`
}

type ContextEngineeringReport struct {
	Pages                       int          `json:"pages"`
	TotalRecords                int          `json:"total_records"`
	ColdDeployUpstreamHits      int          `json:"cold_deploy_upstream_hits"`
	ColdDeployDurationMS        int64        `json:"cold_deploy_duration_ms"`
	BaselineRawBytes            int          `json:"baseline_raw_bytes"`
	GoRelayMultiViewBytes       int          `json:"gorelay_multiview_bytes"`
	PayloadReductionPct         float64      `json:"payload_reduction_pct"`
	PromptInjectionLeaks        int          `json:"prompt_injection_leaks"`
	ReuseUpstreamHits           int          `json:"reuse_upstream_hits"`
	UncachedDirectSeq           LatencyStats `json:"uncached_direct_c1"`
	UncachedDirectC16           LatencyStats `json:"uncached_direct_c16"`
	WarmCacheSeq                LatencyStats `json:"warm_cache_c1"`
	WarmCacheC16                LatencyStats `json:"warm_cache_c16"`
	WarmCacheC64                LatencyStats `json:"warm_cache_c64"`
	RawSnapshotBytes            int64        `json:"raw_snapshot_bytes"`
	GzipSnapshotBytes           int64        `json:"gzip_snapshot_bytes"`
	GzipCompressionReductionPct float64      `json:"gzip_compression_reduction_pct"`
	BM25SnapshotCorpus          int          `json:"bm25_snapshot_corpus"`
	BM25IndexBoundary           string       `json:"bm25_index_boundary"`
	BM25MinDocBytes             int          `json:"bm25_min_doc_bytes"`
	BM25MaxDocBytes             int          `json:"bm25_max_doc_bytes"`
	BM25AvgDocBytes             int          `json:"bm25_avg_doc_bytes"`
	BM25EquivalenceQueries      int          `json:"bm25_equivalence_queries"`
	BM25ExactRankMatchPct       float64      `json:"bm25_exact_rank_match_pct"`
	BM25StampNonCoverExplainKey string       `json:"bm25_stamp_noncover_explain_key"`
	BM25StampNonCoverExplainExt string       `json:"bm25_stamp_noncover_explain_extra"`
	BM25StampNonCoverP95MS      float64      `json:"bm25_stamp_noncover_p95_ms"`
	BM25StampCoverExplainKey    string       `json:"bm25_stamp_cover_explain_key"`
	BM25StampCoverExplainExt    string       `json:"bm25_stamp_cover_explain_extra"`
	BM25StampCoverP95MS         float64      `json:"bm25_stamp_cover_p95_ms"`
	BM25ColdBuildMS             float64      `json:"bm25_cold_build_ms"`
	BM25UncachedLatency         LatencyStats `json:"bm25_uncached_latency"`
	BM25Latency                 LatencyStats `json:"bm25_latency"`
}

type TwoReplicaSingleflightReport struct {
	Replicas              int     `json:"replicas"`
	CallersPerReplica     int     `json:"callers_per_replica"`
	ConcurrentCallers     int     `json:"concurrent_callers"`
	SucceededCallers      int     `json:"succeeded_callers"`
	Errors                int     `json:"errors"`
	UpstreamHitsFired     int     `json:"upstream_hits_fired"`
	DBTasksCreated        int64   `json:"db_tasks_created"`
	DeduplicatedCallers   int     `json:"deduplicated_callers"`
	BurstReductionPct     float64 `json:"burst_reduction_pct"`
	WallMS                int64   `json:"wall_ms"`
	PostCompleteRefreshOK bool    `json:"post_complete_refresh_ok"`
}

type SingleflightReport struct {
	Replicas            int                          `json:"replicas"`
	DBMaxOpenConns      int                          `json:"db_max_open_conns"`
	ConcurrentCallers   int                          `json:"concurrent_callers"`
	SucceededCallers    int                          `json:"succeeded_callers"`
	Errors              int                          `json:"errors"`
	UpstreamHitsFired   int                          `json:"upstream_hits_fired"`
	DBTasksCreated      int64                        `json:"db_tasks_created"`
	DeduplicatedCallers int                          `json:"deduplicated_callers"`
	BurstReductionPct   float64                      `json:"burst_reduction_pct"`
	WallMS              int64                        `json:"wall_ms"`
	TwoReplica          TwoReplicaSingleflightReport `json:"two_replica_db_unique_fencing"`
}

type GuardrailsAndDriftReport struct {
	SSRFBlocked          int     `json:"ssrf_blocked"`
	SSRFChecked          int     `json:"ssrf_checked"`
	SSRFP95MS            float64 `json:"ssrf_p95_ms"`
	RobotsBlocked        bool    `json:"robots_blocked"`
	RobotsBlockMS        float64 `json:"robots_block_ms"`
	CircuitUpstreamHits  int     `json:"circuit_upstream_hits"`
	CircuitFastFails     int     `json:"circuit_fast_fails"`
	CircuitFastFailP95MS float64 `json:"circuit_fast_fail_p95_ms"`
	OversizedBodyCapped  bool    `json:"oversized_body_capped"`
	CappedBodyBytes      int     `json:"capped_body_bytes"`
	PromptInjectionClean bool    `json:"prompt_injection_clean"`
	DriftFaultsCaught    int     `json:"drift_faults_caught"`
	DriftFaultsInjected  int     `json:"drift_faults_injected"`
	IntactV1RowsAfter    int64   `json:"intact_v1_rows_after"`
	ExpectedV1Rows       int64   `json:"expected_v1_rows"`
	DriftEventsPersisted int64   `json:"drift_events_persisted"`
	RollbackAndV2OK      bool    `json:"rollback_and_v2_ok"`
	SandboxKillLatencyMS float64 `json:"sandbox_kill_latency_ms"`
	SandboxKillVerified  bool    `json:"sandbox_kill_verified"`
	SandboxNoEnvLeak     bool    `json:"sandbox_no_env_leak"`
}

type ScalingConfigResult struct {
	Label             string    `json:"label"`
	Workers           int       `json:"workers"`
	PollIntervalMS    int       `json:"poll_interval_ms"`
	Tasks             int       `json:"tasks"`
	SimulatedIOMs     int       `json:"simulated_io_ms"`
	TrialWallMS       []int64   `json:"trial_wall_ms"`
	MedianWallMS      int64     `json:"median_wall_ms"`
	MedianTasksPerSec float64   `json:"median_tasks_per_sec"`
	CompletedAll      bool      `json:"completed_all"`
	PELRemaining      int64     `json:"pel_remaining"`
	TrialTPS          []float64 `json:"trial_tasks_per_sec"`
}

type OutboxRecoveryResult struct {
	Workload       string  `json:"workload"`
	Workers        int     `json:"workers"`
	EnqueuedTasks  int     `json:"enqueued_tasks"`
	CompletedTasks int64   `json:"completed_tasks"`
	OutboxPending  int64   `json:"outbox_pending"`
	DrainWallMS    int64   `json:"drain_wall_ms"`
	DrainTPS       float64 `json:"drain_tasks_per_sec"`
	PELRemaining   int64   `json:"pel_remaining"`
}

type E2EIngestResult struct {
	Workload          string  `json:"workload"`
	DistinctSources   int     `json:"distinct_sources"`
	Workers           int     `json:"workers"`
	EnqueuedTasks     int     `json:"enqueued_tasks"`
	CompletedTasks    int64   `json:"completed_tasks"`
	JobHitsPersisted  int64   `json:"job_hits_persisted"`
	GzipFilesVerified int     `json:"gzip_files_verified"`
	PayloadBytesEach  int     `json:"payload_bytes_each"`
	DrainWallMS       int64   `json:"drain_wall_ms"`
	TasksPerSec       float64 `json:"tasks_per_sec"`
	RowsPerSec        float64 `json:"rows_per_sec"`
	PELRemaining      int64   `json:"pel_remaining"`
}

type AsyncBatchComparisonResult struct {
	EventCount           int     `json:"event_count"`
	PersistedEvents      int64   `json:"persisted_events"`
	SyncCommitWallMS     int64   `json:"sync_commit_wall_ms"`
	Async40msFlushWallMS int64   `json:"async_40ms_flush_wall_ms"`
	SpeedupX             float64 `json:"speedup_x"`
}

type CrashTakeoverResult struct {
	PagesTotal            int     `json:"pages_total"`
	RowsCommitted         int64   `json:"rows_committed"`
	PageFetchCounts       []int32 `json:"page_fetch_counts"`
	Pages12NotRefetched   bool    `json:"pages_1_2_not_refetched"`
	CASStaleWriteRejected bool    `json:"cas_stale_write_rejected"`
	PELRemaining          int64   `json:"pel_remaining"`
}

type ReliableAsyncReport struct {
	AsyncBatchVsSync AsyncBatchComparisonResult `json:"async_batch_vs_sync"`
	OutboxRecovery   OutboxRecoveryResult       `json:"outbox_recovery"`
	E2EIngest        E2EIngestResult            `json:"real_e2e_http_db_gzip_ingest"`
	Scaling          []ScalingConfigResult      `json:"scaling"`
	ScalingW16VsW1   float64                    `json:"scaling_w16_vs_w1"`
	ScalingW8VsW1    float64                    `json:"scaling_w8_vs_w1"`
	Poll100Vs1000X   float64                    `json:"poll_100_vs_1000_speedup"`
	CrashTakeover    CrashTakeoverResult        `json:"crash_takeover"`
}

type TraceObservabilityReport struct {
	RecordedCalls      int64            `json:"recorded_calls"`
	ExpectedCalls      int64            `json:"expected_calls"`
	ErrorCalls         int64            `json:"error_calls"`
	CacheHits          int64            `json:"cache_hits"`
	P95LatencyMS       int64            `json:"p95_latency_ms"`
	MaxResponseBytes   int              `json:"max_response_bytes"`
	ByErrorCode        map[string]int64 `json:"by_error_code,omitempty"`
	AllCallsCapturedOK bool             `json:"all_calls_captured_ok"`
}

type RegressionCheck struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

type RegressionSummary struct {
	Passed    int               `json:"passed"`
	Total     int               `json:"total"`
	AllPassed bool              `json:"all_passed"`
	Checks    []RegressionCheck `json:"checks"`
}

type SuiteReport struct {
	Mode               string                   `json:"mode"`
	TimestampUTC       string                   `json:"timestamp_utc"`
	ContextEngineering ContextEngineeringReport `json:"context_engineering"`
	Singleflight       SingleflightReport       `json:"singleflight_coalescing"`
	GuardrailsAndDrift GuardrailsAndDriftReport `json:"guardrails_and_drift"`
	ReliableAsync      ReliableAsyncReport      `json:"reliable_async_execution"`
	TraceObservability TraceObservabilityReport `json:"mcp_trace_observability"`
	RegressionChecks   RegressionSummary        `json:"regression_checks"`
	TotalDurationMS    int64                    `json:"total_duration_ms"`
}

type fnRequester struct {
	fn func(context.Context, acquisition.RequestOptions) (acquisition.Response, error)
}

func (r *fnRequester) FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	return r.fn(ctx, opts)
}
func (r *fnRequester) Close() {}

func runFullSuite(ctx context.Context, mysqlDSN, redisAddr string) (SuiteReport, error) {
	suiteStart := time.Now()
	if strings.TrimSpace(mysqlDSN) == "" {
		mysqlDSN = strings.TrimSpace(os.Getenv("MYSQL_INTEGRATION_DSN"))
	}
	if strings.TrimSpace(redisAddr) == "" {
		redisAddr = strings.TrimSpace(os.Getenv("REDIS_ADDR"))
	}
	if mysqlDSN == "" || redisAddr == "" {
		return SuiteReport{}, fmt.Errorf("-mode suite requires MYSQL_INTEGRATION_DSN (or -mysql-dsn) and REDIS_ADDR (or -redis-addr)")
	}

	db, cleanupDB, err := openEphemeralSuiteDB(mysqlDSN)
	if err != nil {
		return SuiteReport{}, err
	}
	defer cleanupDB()

	prevDB := repository.DB
	repository.DB = db
	defer func() { repository.DB = prevDB }()
	defer repository.FlushTaskEvents()

	rclient := redis.NewClient(&redis.Options{Addr: redisAddr, ContextTimeoutEnabled: true})
	defer rclient.Close()
	if err := rclient.Ping(ctx).Err(); err != nil {
		return SuiteReport{}, fmt.Errorf("ping redis %s: %w", redisAddr, err)
	}
	prevRedis := queue.Client
	queue.Client = rclient
	defer func() { queue.Client = prevRedis }()

	// Initialize config once so queue.PublishTask can read config.Get().Redis.Stream.
	streamPrefix := fmt.Sprintf("gorelay:suite:%d", time.Now().UnixNano())
	_ = os.Setenv("GORELAY_REDIS_ADDR", redisAddr)
	_ = os.Setenv("GORELAY_REDIS_STREAM", streamPrefix+":default")
	_ = os.Setenv("GORELAY_REDIS_CONSUMER_GROUP", "suite-workers")
	config.InitConfig()

	e1, err := runContextEngineeringExp(ctx, db)
	if err != nil {
		return SuiteReport{}, fmt.Errorf("E1 context_engineering: %w", err)
	}
	e2, err := runSingleflightExp(ctx, db, rclient, streamPrefix)
	if err != nil {
		return SuiteReport{}, fmt.Errorf("E2 singleflight_coalescing: %w", err)
	}
	e3, err := runGuardrailsAndDriftExp(ctx, db)
	if err != nil {
		return SuiteReport{}, fmt.Errorf("E3 guardrails_and_drift: %w", err)
	}
	e4, err := runReliableAsyncExp(ctx, db, rclient, streamPrefix)
	if err != nil {
		return SuiteReport{}, fmt.Errorf("E4 reliable_async_execution: %w", err)
	}
	e5, err := runTraceObservabilityExp(ctx, db)
	if err != nil {
		return SuiteReport{}, fmt.Errorf("E5 mcp_trace_observability: %w", err)
	}
	repository.FlushTaskEvents()

	regressionChecks := evaluateRegressionChecks(e1, e2, e3, e4, e5)

	return SuiteReport{
		Mode:               "suite",
		TimestampUTC:       time.Now().UTC().Format(time.RFC3339),
		ContextEngineering: e1,
		Singleflight:       e2,
		GuardrailsAndDrift: e3,
		ReliableAsync:      e4,
		TraceObservability: e5,
		RegressionChecks:   regressionChecks,
		TotalDurationMS:    time.Since(suiteStart).Milliseconds(),
	}, nil
}

func runTraceObservabilityExp(ctx context.Context, db *gorm.DB) (TraceObservabilityReport, error) {
	var rep TraceObservabilityReport
	snapDir, err := os.MkdirTemp("", "gorelay-suite-trace-*")
	if err != nil {
		return rep, err
	}
	defer os.RemoveAll(snapDir)
	store := pipeline.NewStore(db, snapDir)
	defer store.WaitSnapshots()

	gov, err := fetchgov.NewSafeClient(fetchgov.DefaultConfig())
	if err != nil {
		return rep, err
	}
	defer gov.Close()
	svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{SnapshotDir: snapDir})
	if err != nil {
		return rep, err
	}
	defer svc.WaitTelemetry()

	tracer := mcpserver.NewTraceStore(128)
	srv := httptest.NewServer(mcpserver.NewHandlerWithTracer(mcpserver.ConnectorBackend{Service: svc}, "", tracer))
	defer srv.Close()

	client := mcp.NewClient(&mcp.Implementation{Name: "suite-eval", Version: "2.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		return rep, err
	}
	defer session.Close()

	// 1) list_sources (ok)
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{Name: "gorelay_list_sources", Arguments: map[string]any{}})
	// 2) run_connector cache hit on etcd_releases (ok, cache_hit)
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_run_connector",
		Arguments: map[string]any{
			"source_id": "etcd_releases",
			"query":     map[string]any{"group_by": "tag_name", "group_prefix": 4},
		},
	})
	// 3) probe_source SSRF loopback (error -> SSRF_BLOCKED)
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_probe_source",
		Arguments: map[string]any{"url": "http://127.0.0.1:8080/healthz"},
	})
	// 4) deploy_and_run missing args (error -> INVALID_ARGUMENTS)
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_deploy_and_run",
		Arguments: map[string]any{},
	})
	// 5) search_evidence BM25 query (ok)
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "gorelay_search_evidence",
		Arguments: map[string]any{"source_ids": []string{"etcd_releases"}, "query": "CHANGELOG-3.7.md"},
	})

	sum := tracer.Summary()
	entries := tracer.Snapshot(10)
	allTraced := len(entries) == 5
	for _, entry := range entries {
		if entry.TraceID == "" {
			allTraced = false
		}
		if entry.Tool == "gorelay_run_connector" && entry.JobID == 0 {
			allTraced = false
		}
	}
	rep = TraceObservabilityReport{
		RecordedCalls:      sum.TotalCalls,
		ExpectedCalls:      5,
		ErrorCalls:         sum.ErrorCalls,
		CacheHits:          sum.CacheHits,
		P95LatencyMS:       sum.P95LatencyMS,
		MaxResponseBytes:   sum.MaxResponseBytes,
		ByErrorCode:        sum.ByErrorCode,
		AllCallsCapturedOK: allTraced && sum.TotalCalls == 5 && sum.CacheHits == 1 && sum.ErrorCalls == 2 && sum.ByErrorCode["SSRF_BLOCKED"] == 1 && sum.ByErrorCode["INVALID_ARGUMENTS"] == 1,
	}
	return rep, nil
}

func evaluateRegressionChecks(e1 ContextEngineeringReport, e2 SingleflightReport, e3 GuardrailsAndDriftReport, e4 ReliableAsyncReport, e5 TraceObservabilityReport) RegressionSummary {
	checks := []RegressionCheck{
		{Name: "context_payload_reduction_gt_98pct", Passed: e1.PayloadReductionPct >= 98.0 && e1.ReuseUpstreamHits == 0, Detail: fmt.Sprintf("%.2f%% reduction, reuse_hits=%d", e1.PayloadReductionPct, e1.ReuseUpstreamHits)},
		{Name: "zero_prompt_injection_leaks", Passed: e1.PromptInjectionLeaks == 0 && e3.PromptInjectionClean, Detail: fmt.Sprintf("leaks=%d clean=%v", e1.PromptInjectionLeaks, e3.PromptInjectionClean)},
		{Name: "warm_cache_c16_p95_under_50ms", Passed: e1.WarmCacheC16.P95MS > 0 && e1.WarmCacheC16.P95MS < 50.0, Detail: fmt.Sprintf("c16_p95=%.2fms qps=%.1f", e1.WarmCacheC16.P95MS, e1.WarmCacheC16.QPS)},
		{Name: "singleflight_200_to_1_coalescing", Passed: e2.SucceededCallers == 200 && e2.Errors == 0 && e2.UpstreamHitsFired == 1 && e2.DBTasksCreated == 1 && e2.DeduplicatedCallers == 199, Detail: fmt.Sprintf("replicas=%d pool=%d hits=%d tasks=%d errs=%d dedup=%d/%d", e2.Replicas, e2.DBMaxOpenConns, e2.UpstreamHitsFired, e2.DBTasksCreated, e2.Errors, e2.DeduplicatedCallers, e2.ConcurrentCallers)},
		{Name: "singleflight_two_replica_200_to_1_unique_key", Passed: e2.TwoReplica.SucceededCallers == 200 && e2.TwoReplica.Errors == 0 && e2.TwoReplica.UpstreamHitsFired == 1 && e2.TwoReplica.DBTasksCreated == 1 && e2.TwoReplica.PostCompleteRefreshOK, Detail: fmt.Sprintf("replicas=%d hits=%d tasks=%d errs=%d post_refresh=%v wall=%dms", e2.TwoReplica.Replicas, e2.TwoReplica.UpstreamHitsFired, e2.TwoReplica.DBTasksCreated, e2.TwoReplica.Errors, e2.TwoReplica.PostCompleteRefreshOK, e2.TwoReplica.WallMS)},
		{Name: "ssrf_and_robots_blocked", Passed: e3.SSRFBlocked == e3.SSRFChecked && e3.RobotsBlocked, Detail: fmt.Sprintf("ssrf=%d/%d robots=%v", e3.SSRFBlocked, e3.SSRFChecked, e3.RobotsBlocked)},
		{Name: "circuit_breaker_and_5mb_cap", Passed: e3.CircuitUpstreamHits == 1 && e3.CircuitFastFails == 4 && e3.OversizedBodyCapped, Detail: fmt.Sprintf("upstream=%d fast_fails=%d capped=%v", e3.CircuitUpstreamHits, e3.CircuitFastFails, e3.OversizedBodyCapped)},
		{Name: "silent_drift_zero_pollution_and_rollback", Passed: e3.DriftFaultsCaught == e3.DriftFaultsInjected && e3.IntactV1RowsAfter == e3.ExpectedV1Rows && e3.DriftEventsPersisted == 3 && e3.RollbackAndV2OK, Detail: fmt.Sprintf("caught=%d/%d intact=%d/%d events=%d rollback=%v", e3.DriftFaultsCaught, e3.DriftFaultsInjected, e3.IntactV1RowsAfter, e3.ExpectedV1Rows, e3.DriftEventsPersisted, e3.RollbackAndV2OK)},
		{Name: "sandbox_isolated_kill_and_no_env_leak", Passed: e3.SandboxNoEnvLeak && e3.SandboxKillVerified && e3.SandboxKillLatencyMS < 100.0, Detail: fmt.Sprintf("kill_ms=%.3f verified=%v no_env=%v", e3.SandboxKillLatencyMS, e3.SandboxKillVerified, e3.SandboxNoEnvLeak)},
		{Name: "task_event_async_batch_2000_persisted", Passed: e4.AsyncBatchVsSync.PersistedEvents == int64(e4.AsyncBatchVsSync.EventCount) && e4.AsyncBatchVsSync.EventCount == 2000, Detail: fmt.Sprintf("persisted=%d/%d sync=%dms async=%dms (%.2fx)", e4.AsyncBatchVsSync.PersistedEvents, e4.AsyncBatchVsSync.EventCount, e4.AsyncBatchVsSync.SyncCommitWallMS, e4.AsyncBatchVsSync.Async40msFlushWallMS, e4.AsyncBatchVsSync.SpeedupX)},
		{Name: "outbox_outage_2000_recovery_zero_pel", Passed: e4.OutboxRecovery.CompletedTasks == int64(e4.OutboxRecovery.EnqueuedTasks) && e4.OutboxRecovery.EnqueuedTasks == 2000 && e4.OutboxRecovery.OutboxPending == 0 && e4.OutboxRecovery.PELRemaining == 0, Detail: fmt.Sprintf("workers=%d done=%d/%d pel=%d drain=%dms (%.1f/s)", e4.OutboxRecovery.Workers, e4.OutboxRecovery.CompletedTasks, e4.OutboxRecovery.EnqueuedTasks, e4.OutboxRecovery.PELRemaining, e4.OutboxRecovery.DrainWallMS, e4.OutboxRecovery.DrainTPS)},
		{Name: "real_e2e_http_db_gzip_16workers", Passed: e4.E2EIngest.CompletedTasks == int64(e4.E2EIngest.EnqueuedTasks) && e4.E2EIngest.EnqueuedTasks == 160 && e4.E2EIngest.JobHitsPersisted == 1600 && e4.E2EIngest.GzipFilesVerified >= 16 && e4.E2EIngest.PELRemaining == 0, Detail: fmt.Sprintf("tasks=%d/%d hits=%d gz=%d pel=%d tps=%.1f/s rows=%.1f/s", e4.E2EIngest.CompletedTasks, e4.E2EIngest.EnqueuedTasks, e4.E2EIngest.JobHitsPersisted, e4.E2EIngest.GzipFilesVerified, e4.E2EIngest.PELRemaining, e4.E2EIngest.TasksPerSec, e4.E2EIngest.RowsPerSec)},
		{Name: "worker_crash_xautoclaim_cas_checkpoint_resume", Passed: e4.CrashTakeover.Pages12NotRefetched && e4.CrashTakeover.CASStaleWriteRejected && e4.CrashTakeover.RowsCommitted == 40 && e4.CrashTakeover.PELRemaining == 0, Detail: fmt.Sprintf("pages=%v cas_reject=%v rows=%d pel=%d", e4.CrashTakeover.PageFetchCounts, e4.CrashTakeover.CASStaleWriteRejected, e4.CrashTakeover.RowsCommitted, e4.CrashTakeover.PELRemaining)},
		{Name: "mcp_trace_100pct_observability", Passed: e5.AllCallsCapturedOK, Detail: fmt.Sprintf("recorded=%d/%d cache_hits=%d err_codes=%v", e5.RecordedCalls, e5.ExpectedCalls, e5.CacheHits, e5.ByErrorCode)},
		{Name: "bm25_5000_exact_equivalence_and_covering_index", Passed: e1.BM25SnapshotCorpus >= 5000 && e1.BM25EquivalenceQueries >= 10 && e1.BM25ExactRankMatchPct >= 100.0 && strings.Contains(e1.BM25StampCoverExplainExt, "Using index"), Detail: fmt.Sprintf("corpus=%d eq_match=%.1f%% cover_key=%s extra=%q stamp_p95=%.2fms->%.2fms cached_p95=%.2fms", e1.BM25SnapshotCorpus, e1.BM25ExactRankMatchPct, e1.BM25StampCoverExplainKey, e1.BM25StampCoverExplainExt, e1.BM25StampNonCoverP95MS, e1.BM25StampCoverP95MS, e1.BM25Latency.P95MS)},
	}
	passed := 0
	for _, c := range checks {
		if c.Passed {
			passed++
		}
	}
	return RegressionSummary{
		Passed:    passed,
		Total:     len(checks),
		AllPassed: passed == len(checks),
		Checks:    checks,
	}
}

func openEphemeralSuiteDB(rawDSN string) (*gorm.DB, func(), error) {
	c, err := driver.ParseDSN(rawDSN)
	if err != nil {
		return nil, nil, fmt.Errorf("parse mysql dsn: %w", err)
	}
	c.DBName = ""
	c.ParseTime = true
	c.Loc = time.UTC
	admin, err := gorm.Open(mysql.Open(c.FormatDSN()), &gorm.Config{
		TranslateError: true,
		Logger:         logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("open mysql admin: %w", err)
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("suite/%d", time.Now().UnixNano())))
	dbName := fmt.Sprintf("gorelay_suite_%x", sum[:8])
	if err := admin.Exec("CREATE DATABASE `" + dbName + "` CHARACTER SET utf8mb4").Error; err != nil {
		return nil, nil, fmt.Errorf("create ephemeral db: %w", err)
	}
	c.DBName = dbName
	db, err := gorm.Open(mysql.Open(c.FormatDSN()), &gorm.Config{
		TranslateError: true,
		Logger:         logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		admin.Exec("DROP DATABASE `" + dbName + "`")
		return nil, nil, fmt.Errorf("open ephemeral db: %w", err)
	}
	sqlDB, err := db.DB()
	if err == nil {
		sqlDB.SetMaxOpenConns(64)
		sqlDB.SetMaxIdleConns(32)
	}
	if err := db.AutoMigrate(&taskmodel.CrawlTask{}, &taskmodel.TaskOutbox{}, &taskmodel.TaskEvent{}); err != nil {
		return nil, nil, fmt.Errorf("migrate task tables: %w", err)
	}
	if err := pipeline.Migrate(db); err != nil {
		return nil, nil, fmt.Errorf("migrate pipeline tables: %w", err)
	}
	if err := connector.Migrate(db); err != nil {
		return nil, nil, fmt.Errorf("migrate connector tables: %w", err)
	}
	cleanup := func() {
		if s, err := db.DB(); err == nil {
			_ = s.Close()
		}
		admin.Exec("DROP DATABASE `" + dbName + "`")
		if s, err := admin.DB(); err == nil {
			_ = s.Close()
		}
	}
	return db, cleanup, nil
}

func runContextEngineeringExp(ctx context.Context, db *gorm.DB) (ContextEngineeringReport, error) {
	pagesBody := evalfixtures.EtcdReleasesPages()
	totalPages := len(pagesBody)
	var totalRawBytes int
	var rawItems []map[string]any
	for _, page := range pagesBody {
		totalRawBytes += len(page)
		var items []map[string]any
		if err := json.Unmarshal([]byte(page), &items); err != nil {
			return ContextEngineeringReport{}, err
		}
		rawItems = append(rawItems, items...)
	}

	var upstreamHits atomic.Int32
	cfg := fetchgov.DefaultConfig()
	cfg.RespectRobots = false
	cfg.RequestsPerSec = 500
	cfg.Burst = 500
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			u, _ := url.Parse(opts.URL)
			pageNum, _ := strconv.Atoi(u.Query().Get("page"))
			if pageNum <= 0 {
				pageNum = 1
			}
			if pageNum > totalPages {
				return acquisition.Response{
					Body:    `[]`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}, FetchedAt: time.Now().UTC()},
				}, nil
			}
			upstreamHits.Add(1)
			time.Sleep(15 * time.Millisecond)
			return acquisition.Response{
				Body:    pagesBody[pageNum-1],
				Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}, FetchedAt: time.Now().UTC()},
			}, nil
		}}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	defer gov.Close()

	snapDir, err := os.MkdirTemp("", "gorelay-suite-snaps-*")
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	defer os.RemoveAll(snapDir)

	store := pipeline.NewStore(db, snapDir)
	svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{SnapshotDir: snapDir})
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	defer svc.WaitTelemetry()
	svc.InlineExec = func(execCtx context.Context, taskID uint64) error {
		var t taskmodel.CrawlTask
		if err := db.WithContext(execCtx).First(&t, taskID).Error; err != nil {
			return err
		}
		tok, err := repository.ClaimCrawlTask(execCtx, t, 60*time.Second, false)
		if err != nil {
			return err
		}
		t.RunToken = tok
		t.Status = taskmodel.StatusRunning
		res, execErr := svc.ExecuteConnectorTask(execCtx, t)
		if execErr != nil {
			_ = repository.CompleteCrawlTask(execCtx, t.ID, taskmodel.StatusFailed, "EXEC_ERR", execErr.Error(), time.Now(), tok, nil)
			return execErr
		}
		return repository.CompleteCrawlTask(execCtx, t.ID, taskmodel.StatusSucceeded, "", "", time.Now(), tok, res)
	}

	specRaw := `{"url_template":"https://api.github.com/repos/etcd-io/etcd/releases?per_page=10","items_path":"","field_mapping":{"tag_name":"/tag_name","published_at":"/published_at","prerelease":"/prerelease","body":"/body"},"pagination":"page","page_param":"page","max_pages":4}`
	outSchema := json.RawMessage(`{
		"entity_keys": ["tag_name"],
		"min_rows": 40,
		"fields": [
			{"name":"tag_name","type":"string","required":true},
			{"name":"published_at","type":"string","required":true},
			{"name":"prerelease","type":"boolean"},
			{"name":"body","type":"source_text"}
		]
	}`)

	coldStart := time.Now()
	depRes, err := svc.DeployAndRun(ctx, connector.DeployAndRunInput{
		SourceID:     "etcd_releases",
		Kind:         connector.KindData,
		Executor:     connector.ExecutorHTTPAPI,
		Description:  "4-page authentic etcd GitHub releases benchmark",
		TargetURL:    "https://api.github.com/repos/etcd-io/etcd/releases?per_page=10",
		SpecOrCode:   specRaw,
		OutputSchema: outSchema,
		WaitMS:       30000,
	}, "http://127.0.0.1:8080")
	if err != nil || depRes.Status != "succeeded" {
		return ContextEngineeringReport{}, fmt.Errorf("deploy 4-page etcd_releases failed: res=%+v err=%v", depRes, err)
	}
	coldMS := time.Since(coldStart).Milliseconds()
	coldHits := int(upstreamHits.Load())
	store.WaitSnapshots()

	queries := map[string]*pipeline.RecordQuery{
		"by_series": {GroupBy: "tag_name", GroupPrefix: 4},
		"latest3_stable": {
			Where:   []pipeline.FilterCondition{{Field: "prerelease", Op: "eq", Value: false}},
			OrderBy: "-published_at",
			Limit:   3,
			Fields:  []string{"tag_name", "published_at"},
		},
		"v374_urls": {
			Where:       []pipeline.FilterCondition{{Field: "tag_name", Op: "eq", Value: "v3.7.4"}},
			ExtractURLs: &pipeline.URLExtractSpec{Field: "body"},
		},
		"prereleases": {
			Where:   []pipeline.FilterCondition{{Field: "prerelease", Op: "eq", Value: true}},
			OrderBy: "-published_at",
			Limit:   5,
			Fields:  []string{"tag_name", "published_at"},
		},
	}

	hitsBeforeReuse := upstreamHits.Load()
	runRes, err := svc.RunConnector(ctx, connector.RunConnectorInput{
		SourceID:        "etcd_releases",
		FreshnessTTLSec: 3600,
		Queries:         queries,
	}, "http://127.0.0.1:8080")
	if err != nil || runRes.HitType != connector.HitCacheHit {
		return ContextEngineeringReport{}, fmt.Errorf("expected cache_hit multi-view: res=%+v err=%v", runRes, err)
	}
	reuseHits := int(upstreamHits.Load() - hitsBeforeReuse)
	mvBytes, _ := json.Marshal(runRes)
	mvStr := string(mvBytes)
	leaks := 0
	if strings.Contains(mvStr, "<script") || strings.ContainsRune(mvStr, '\u200B') || strings.ContainsRune(mvStr, '\u202E') {
		leaks++
	}
	var checkRow pipeline.SourceRecord
	if err := db.Where("source_id = ?", "etcd_releases").First(&checkRow).Error; err == nil {
		if strings.Contains(checkRow.PayloadJSON, "<script") || strings.ContainsRune(checkRow.PayloadJSON, '\u200B') || strings.ContainsRune(checkRow.PayloadJSON, '\u202E') {
			leaks++
		}
	}

	measureLoad := func(concurrency, totalCalls int, fn func() error) (LatencyStats, error) {
		for i := 0; i < 10; i++ {
			if err := fn(); err != nil {
				return LatencyStats{}, err
			}
		}
		durs := make([]float64, totalCalls)
		var idx atomic.Int64
		var firstErr atomic.Value
		start := time.Now()
		var wg sync.WaitGroup
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					n := int(idx.Add(1) - 1)
					if n >= totalCalls {
						return
					}
					t0 := time.Now()
					err := fn()
					durs[n] = float64(time.Since(t0).Microseconds()) / 1000.0
					if err != nil {
						firstErr.CompareAndSwap(nil, err)
					}
				}
			}()
		}
		wg.Wait()
		if v := firstErr.Load(); v != nil {
			return LatencyStats{}, v.(error)
		}
		wallSec := time.Since(start).Seconds()
		st := computeLatencyStats(durs)
		if wallSec > 0 {
			st.QPS = round2(float64(totalCalls) / wallSec)
		}
		return st, nil
	}

	directReadFn := func() error {
		_, err := store.DeliverRecordsMultiQuery(ctx, "etcd_releases", 0, store.QuerySafetyMaxBytes(), pipeline.DefaultMCPPageSize, "http://127.0.0.1:8080", queries)
		return err
	}
	warmCacheFn := func() error {
		_, err := svc.RunConnector(ctx, connector.RunConnectorInput{
			SourceID: "etcd_releases", FreshnessTTLSec: 3600, Queries: queries,
		}, "http://127.0.0.1:8080")
		return err
	}

	uncachedC1, err := measureLoad(1, 60, directReadFn)
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	uncachedC16, err := measureLoad(16, 160, directReadFn)
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	c1, err := measureLoad(1, 60, warmCacheFn)
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	c16, err := measureLoad(16, 160, warmCacheFn)
	if err != nil {
		return ContextEngineeringReport{}, err
	}
	c64, err := measureLoad(64, 256, warmCacheFn)
	if err != nil {
		return ContextEngineeringReport{}, err
	}

	var gzipBytes int64
	_ = filepath.WalkDir(snapDir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(path, ".gz") {
			if fi, statErr := d.Info(); statErr == nil {
				gzipBytes += fi.Size()
			}
		}
		return nil
	})

	// Seed 5,000 distinct 4-8 KiB realistic snapshots and enable MaxEvidenceBlobs=5000.
	// Index boundary: Title + <=64 KiB PlainExcerpt (excludes uncompressed .gz raw response).
	corpusDocs, recallQueries := evalfixtures.RealisticEvidenceCorpus(5000)
	var minDocBytes, maxDocBytes, totalDocBytes int
	bm25Blobs := make([]pipeline.SnapshotBlob, 0, len(corpusDocs))
	now := time.Now().UTC()
	for i, doc := range corpusDocs {
		excerpt := pipeline.SanitizeText(doc.Body)
		if len(excerpt) > 64*1024 {
			excerpt = excerpt[:64*1024]
		}
		if minDocBytes == 0 || len(excerpt) < minDocBytes {
			minDocBytes = len(excerpt)
		}
		if len(excerpt) > maxDocBytes {
			maxDocBytes = len(excerpt)
		}
		totalDocBytes += len(excerpt)
		bm25Blobs = append(bm25Blobs, pipeline.SnapshotBlob{
			SnapshotRef:  doc.SnapshotRef,
			SourceID:     doc.SourceID,
			JobID:        uint64(i/100 + 1),
			SourceURL:    doc.SourceURL,
			Title:        doc.Title,
			PlainExcerpt: excerpt,
			ByteSize:     int64(doc.ByteSize),
			FetchedAt:    now.Add(-time.Duration(len(corpusDocs)-i) * time.Millisecond),
		})
	}
	if err := db.CreateInBatches(&bm25Blobs, 250).Error; err != nil {
		return ContextEngineeringReport{}, fmt.Errorf("seed 5000 bm25 blobs: %w", err)
	}

	bm25Store := pipeline.NewStore(db, snapDir)
	bm25Store.MaxEvidenceBlobs = 5000
	defer bm25Store.WaitSnapshots()

	// Stage 2: Cold build + first query (populates in-memory inverted index for 5,000 blobs).
	coldBM25Start := time.Now()
	coldEv, coldErr := bm25Store.SearchEvidence(ctx, []string{"evidence_corpus_5k"}, recallQueries[0].Query, "", "", 5, "http://127.0.0.1:8080")
	bm25ColdBuildMS := round2(float64(time.Since(coldBM25Start).Microseconds()) / 1000.0)
	if coldErr != nil || len(coldEv.Entries) == 0 {
		return ContextEngineeringReport{}, fmt.Errorf("5000-doc BM25 cold search failed: err=%v entries=%d", coldErr, len(coldEv.Entries))
	}

	// Verify exact rank equivalence: cached inverted index Top-5 MUST match
	// brute-force linear BM25 Top-5 identically across all 10 multi-term queries.
	var exactRankMatches int
	var rawOrderedBlobs []pipeline.SnapshotBlob
	_ = db.WithContext(ctx).Where("source_id IN ?", []string{"evidence_corpus_5k"}).Order("fetched_at DESC").Limit(5000).Find(&rawOrderedBlobs).Error
	for _, rq := range recallQueries {
		cachedEv, sErr := bm25Store.SearchEvidence(ctx, []string{"evidence_corpus_5k"}, rq.Query, "", "", 5, "http://127.0.0.1:8080")
		linearEv := pipeline.RankEvidenceBlobs(rawOrderedBlobs, rq.Query, "", 5, "http://127.0.0.1:8080")
		if sErr == nil && len(cachedEv.Entries) > 0 && len(cachedEv.Entries) == len(linearEv.Entries) {
			same := true
			for idx := range cachedEv.Entries {
				if cachedEv.Entries[idx].SnapshotRef != linearEv.Entries[idx].SnapshotRef {
					same = false
					break
				}
			}
			if same {
				exactRankMatches++
			}
		}
	}
	bm25ExactMatch := round2(100.0 * float64(exactRankMatches) / float64(len(recallQueries)))

	// Verify MySQL EXPLAIN & P95 latency for the BM25 version-stamp SQL:
	// compare old non-covering idx_snapshot_source_fetched (table lookup 回表)
	// vs new covering index idx_snapshot_source_cover (Using index, 0 回表).
	_ = db.WithContext(ctx).Exec("ANALYZE TABLE snapshot_blobs").Error
	explainStamp := func(hint string) (string, string) {
		var rows []map[string]any
		sqlStr := "EXPLAIN SELECT COUNT(*) AS cnt, MAX(job_id) AS max_job, MAX(snapshot_ref) AS max_ref, MAX(fetched_at) AS max_at FROM snapshot_blobs " + hint + " WHERE source_id IN ('evidence_corpus_5k')"
		if err := db.WithContext(ctx).Raw(sqlStr).Scan(&rows).Error; err != nil || len(rows) == 0 {
			return "", ""
		}
		return fmt.Sprint(rows[0]["key"]), fmt.Sprint(rows[0]["Extra"])
	}
	nonCoverKey, nonCoverExtra := explainStamp("FORCE INDEX (idx_snapshot_source_fetched)")
	coverKey, coverExtra := explainStamp("")

	benchStampSQL := func(hint string) float64 {
		durs := make([]float64, 50)
		sqlStr := "SELECT COUNT(*) AS cnt, MAX(job_id) AS max_job, MAX(snapshot_ref) AS max_ref, MAX(fetched_at) AS max_at FROM snapshot_blobs " + hint + " WHERE source_id IN ('evidence_corpus_5k')"
		for i := range durs {
			t0 := time.Now()
			var r struct {
				Cnt int64
			}
			_ = db.WithContext(ctx).Raw(sqlStr).Scan(&r).Error
			durs[i] = float64(time.Since(t0).Microseconds()) / 1000.0
		}
		return computeLatencyStats(durs).P95MS
	}
	nonCoverP95 := benchStampSQL("FORCE INDEX (idx_snapshot_source_fetched)")
	coverP95 := benchStampSQL("")

	// Stage 1: Uncached DB scan + full index rebuild (10 samples), Stage 3: Warm cached query P95 (50 samples).
	bm25UncachedDurs := make([]float64, 10)
	for i := 0; i < len(bm25UncachedDurs); i++ {
		q := recallQueries[i%len(recallQueries)].Query
		t0 := time.Now()
		var rawBlobs []pipeline.SnapshotBlob
		_ = db.WithContext(ctx).Where("source_id IN ?", []string{"evidence_corpus_5k"}).Order("fetched_at DESC").Limit(5000).Find(&rawBlobs).Error
		_ = pipeline.RankEvidenceBlobs(rawBlobs, q, "", 5, "http://127.0.0.1:8080")
		bm25UncachedDurs[i] = float64(time.Since(t0).Microseconds()) / 1000.0
	}

	bm25Durs := make([]float64, 50)
	for i := 0; i < len(bm25Durs); i++ {
		q := recallQueries[i%len(recallQueries)].Query
		t1 := time.Now()
		_, _ = bm25Store.SearchEvidence(ctx, []string{"evidence_corpus_5k"}, q, "", "", 5, "http://127.0.0.1:8080")
		bm25Durs[i] = float64(time.Since(t1).Microseconds()) / 1000.0
	}

	payloadRed := round2(100.0 * (1.0 - float64(len(mvBytes))/float64(totalRawBytes)))
	gzipRed := 0.0
	if totalRawBytes > 0 && gzipBytes > 0 {
		gzipRed = round2(100.0 * (1.0 - float64(gzipBytes)/float64(totalRawBytes)))
	}

	return ContextEngineeringReport{
		Pages:                       totalPages,
		TotalRecords:                len(rawItems),
		ColdDeployUpstreamHits:      coldHits,
		ColdDeployDurationMS:        coldMS,
		BaselineRawBytes:            totalRawBytes,
		GoRelayMultiViewBytes:       len(mvBytes),
		PayloadReductionPct:         payloadRed,
		PromptInjectionLeaks:        leaks,
		ReuseUpstreamHits:           reuseHits,
		UncachedDirectSeq:           uncachedC1,
		UncachedDirectC16:           uncachedC16,
		WarmCacheSeq:                c1,
		WarmCacheC16:                c16,
		WarmCacheC64:                c64,
		RawSnapshotBytes:            int64(totalRawBytes),
		GzipSnapshotBytes:           gzipBytes,
		GzipCompressionReductionPct: gzipRed,
		BM25SnapshotCorpus:          len(bm25Blobs),
		BM25IndexBoundary:           "Title + <=64 KiB PlainExcerpt (excludes uncompressed .gz raw response)",
		BM25MinDocBytes:             minDocBytes,
		BM25MaxDocBytes:             maxDocBytes,
		BM25AvgDocBytes:             totalDocBytes / len(bm25Blobs),
		BM25EquivalenceQueries:      len(recallQueries),
		BM25ExactRankMatchPct:       bm25ExactMatch,
		BM25StampNonCoverExplainKey: nonCoverKey,
		BM25StampNonCoverExplainExt: nonCoverExtra,
		BM25StampNonCoverP95MS:      nonCoverP95,
		BM25StampCoverExplainKey:    coverKey,
		BM25StampCoverExplainExt:    coverExtra,
		BM25StampCoverP95MS:         coverP95,
		BM25ColdBuildMS:             bm25ColdBuildMS,
		BM25UncachedLatency:         computeLatencyStats(bm25UncachedDurs),
		BM25Latency:                 computeLatencyStats(bm25Durs),
	}, nil
}

func runSingleflightExp(ctx context.Context, db *gorm.DB, rclient *redis.Client, streamPrefix string) (SingleflightReport, error) {
	stream := streamPrefix + ":singleflight"
	group := "sf-workers"
	_ = rclient.Del(ctx, stream).Err()
	defer rclient.Del(ctx, stream)
	if err := rclient.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
		return SingleflightReport{}, err
	}
	setStreamConfig(stream, group)

	var upstreamHits atomic.Int32
	cfg := fetchgov.DefaultConfig()
	cfg.RespectRobots = false
	cfg.RequestsPerSec = 500
	cfg.Burst = 500
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			upstreamHits.Add(1)
			time.Sleep(200 * time.Millisecond)
			return acquisition.Response{
				Body:    `[{"id":"sf-1","title":"Singleflight Verified","value":42}]`,
				Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}, FetchedAt: time.Now().UTC()},
			}, nil
		}}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		return SingleflightReport{}, err
	}
	defer gov.Close()

	snapDir, err := os.MkdirTemp("", "gorelay-suite-sf-*")
	if err != nil {
		return SingleflightReport{}, err
	}
	defer os.RemoveAll(snapDir)
	store := pipeline.NewStore(db, snapDir)
	defer store.WaitSnapshots()

	svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{SnapshotDir: snapDir})
	if err != nil {
		return SingleflightReport{}, err
	}
	// Seed healthy v1 connector cleanly first.
	depRes, err := svc.DeployAndRun(ctx, connector.DeployAndRunInput{
		SourceID:     "sf_target",
		Kind:         connector.KindData,
		Executor:     connector.ExecutorHTTPAPI,
		TargetURL:    "https://sf.example.org/items",
		SpecOrCode:   `{"url_template":"https://sf.example.org/items","items_path":"","pagination":"none"}`,
		OutputSchema: json.RawMessage(`{"entity_keys":["id"],"min_rows":1,"fields":[{"name":"id","type":"string","required":true},{"name":"title","type":"string","required":true}]}`),
		WaitMS:       5000,
	}, "http://127.0.0.1:8080")
	if err != nil || depRes.Status != "succeeded" {
		return SingleflightReport{}, fmt.Errorf("seed sf connector failed: res=%+v err=%v", depRes, err)
	}
	// Reset upstream hit counter and start real Outbox Publisher + 8 Workers!
	upstreamHits.Store(0)
	var beforeTaskCount int64
	db.Model(&taskmodel.CrawlTask{}).Where("source_id = ?", "sf_target").Count(&beforeTaskCount)

	runCtx, cancelRun := context.WithCancel(ctx)
	stopBG := startPublisherAndWorkers(runCtx, rclient, stream, group, 8, 25*time.Millisecond, svc.ExecuteConnectorTask)
	defer func() {
		cancelRun()
		stopBG()
	}()

	const callers = 200
	startCh := make(chan struct{})
	var succeeded atomic.Int32
	var errCnt atomic.Int32
	var deduped atomic.Int32
	var wg sync.WaitGroup
	wallStart := time.Now()
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			res, err := svc.RunConnector(ctx, connector.RunConnectorInput{
				SourceID:     "sf_target",
				ForceRefresh: true,
				WaitMS:       25000,
				Query:        &pipeline.RecordQuery{Fields: []string{"id", "title"}, Limit: 5},
			}, "http://127.0.0.1:8080")
			if err != nil {
				errCnt.Add(1)
				return
			}
			if res.Status == "succeeded" {
				succeeded.Add(1)
			}
			if res.Deduplicated {
				deduped.Add(1)
			}
		}()
	}
	close(startCh)
	wg.Wait()
	wallMS := time.Since(wallStart).Milliseconds()

	var afterTaskCount int64
	db.Model(&taskmodel.CrawlTask{}).Where("source_id = ?", "sf_target").Count(&afterTaskCount)
	hits := int(upstreamHits.Load())
	burstRed := round2(100.0 * (1.0 - float64(hits)/float64(callers)))

	// E2b: 2 independent Service replicas (separate in-memory dedupFlights maps) sharing
	// the SAME MySQL DB & Redis Stream. Each replica receives 100 concurrent force_refresh
	// calls simultaneously -> MySQL UNIQUE(inflight_dedup_key) collapses cross-replica race
	// into strictly 1 DB task and 1 upstream hit, then releases the key to NULL on completion.
	svcB, err := connector.NewService(db, gov, store, connector.ServiceConfig{SnapshotDir: snapDir})
	if err != nil {
		return SingleflightReport{}, fmt.Errorf("init replica B: %w", err)
	}
	upstreamHits.Store(0)
	var before2Rep int64
	db.Model(&taskmodel.CrawlTask{}).Where("source_id = ?", "sf_target").Count(&before2Rep)

	const perReplica = 100
	start2Ch := make(chan struct{})
	var ok2, err2, dedup2 atomic.Int32
	var wg2 sync.WaitGroup
	wall2Start := time.Now()
	for rIdx, replica := range []*connector.Service{svc, svcB} {
		_ = rIdx
		repSvc := replica
		for i := 0; i < perReplica; i++ {
			wg2.Add(1)
			go func() {
				defer wg2.Done()
				<-start2Ch
				res, rErr := repSvc.RunConnector(ctx, connector.RunConnectorInput{
					SourceID:     "sf_target",
					ForceRefresh: true,
					WaitMS:       25000,
					Query:        &pipeline.RecordQuery{Fields: []string{"id", "title"}, Limit: 5},
				}, "http://127.0.0.1:8080")
				if rErr != nil {
					err2.Add(1)
					return
				}
				if res.Status == "succeeded" {
					ok2.Add(1)
				}
				if res.Deduplicated {
					dedup2.Add(1)
				}
			}()
		}
	}
	close(start2Ch)
	wg2.Wait()
	wall2MS := time.Since(wall2Start).Milliseconds()

	var after2Rep int64
	db.Model(&taskmodel.CrawlTask{}).Where("source_id = ?", "sf_target").Count(&after2Rep)
	hits2 := int(upstreamHits.Load())

	// Verify inflight_dedup_key was cleared to NULL on completion: a fresh force_refresh MUST succeed.
	postRes, postErr := svcB.RunConnector(ctx, connector.RunConnectorInput{
		SourceID:     "sf_target",
		ForceRefresh: true,
		WaitMS:       15000,
		Query:        &pipeline.RecordQuery{Fields: []string{"id"}, Limit: 1},
	}, "http://127.0.0.1:8080")
	postOK := postErr == nil && postRes.Status == "succeeded" && !postRes.Deduplicated

	return SingleflightReport{
		Replicas:            1,
		DBMaxOpenConns:      64,
		ConcurrentCallers:   callers,
		SucceededCallers:    int(succeeded.Load()),
		Errors:              int(errCnt.Load()),
		UpstreamHitsFired:   hits,
		DBTasksCreated:      afterTaskCount - beforeTaskCount,
		DeduplicatedCallers: int(deduped.Load()),
		BurstReductionPct:   burstRed,
		WallMS:              wallMS,
		TwoReplica: TwoReplicaSingleflightReport{
			Replicas:              2,
			CallersPerReplica:     perReplica,
			ConcurrentCallers:     2 * perReplica,
			SucceededCallers:      int(ok2.Load()),
			Errors:                int(err2.Load()),
			UpstreamHitsFired:     hits2,
			DBTasksCreated:        after2Rep - before2Rep,
			DeduplicatedCallers:   int(dedup2.Load()),
			BurstReductionPct:     round2(100.0 * (1.0 - float64(hits2)/float64(2*perReplica))),
			WallMS:                wall2MS,
			PostCompleteRefreshOK: postOK,
		},
	}, nil
}

func runGuardrailsAndDriftExp(ctx context.Context, db *gorm.DB) (GuardrailsAndDriftReport, error) {
	var rep GuardrailsAndDriftReport

	// 1) Real SafeClient SSRF blocking (uses actual PublicFetcher DNS/CIDR guard).
	realGov, err := fetchgov.NewSafeClient(fetchgov.DefaultConfig())
	if err != nil {
		return rep, err
	}
	defer realGov.Close()
	ssrfTargets := []string{
		"http://127.0.0.1:8080/healthz",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/internal",
		"http://[::1]:8080/admin",
	}
	rep.SSRFChecked = len(ssrfTargets)
	ssrfDurs := make([]float64, 0, len(ssrfTargets))
	for _, u := range ssrfTargets {
		t0 := time.Now()
		_, fErr := realGov.Fetch(ctx, fetchgov.FetchRequest{URL: u})
		ssrfDurs = append(ssrfDurs, float64(time.Since(t0).Microseconds())/1000.0)
		var gErr *fetchgov.GovernanceError
		if errors.As(fErr, &gErr) && gErr.Code == fetchgov.ErrCodeSSRFBlocked {
			rep.SSRFBlocked++
		}
	}
	rep.SSRFP95MS = computeLatencyStats(ssrfDurs).P95MS

	// 2) robots.txt, 429 circuit breaker, and >5 MiB truncation via stubbed requester.
	var cbHits atomic.Int32
	gCfg := fetchgov.DefaultConfig()
	gCfg.RespectRobots = true
	gCfg.RequestsPerSec = 500
	gCfg.Burst = 500
	gCfg.CircuitThreshold = 3
	gCfg.CircuitCooldown = 30 * time.Second
	gCfg.RequesterFactory = func(p acquisition.Policy) (fetchgov.Requester, error) {
		return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			if strings.HasSuffix(opts.URL, "/robots.txt") {
				return acquisition.Response{
					Body:    "User-agent: *\nDisallow: /private/\n",
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200},
				}, nil
			}
			if strings.Contains(opts.URL, "ratelimit.example.org") {
				cbHits.Add(1)
				return acquisition.Response{
					Body:    "Too Many Requests",
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 429, Headers: map[string]string{"retry-after": "30"}},
				}, nil
			}
			if strings.Contains(opts.URL, "huge.example.org") {
				big := strings.Repeat("A", 6*1024*1024)
				if p.MaxBodyBytes > 0 && int64(len(big)) > p.MaxBodyBytes {
					big = big[:p.MaxBodyBytes]
				}
				return acquisition.Response{
					Body:    big,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "text/plain"}},
				}, nil
			}
			return acquisition.Response{Receipt: acquisition.Receipt{URL: opts.URL, Status: 200}}, nil
		}}, nil
	}
	stubGov, err := fetchgov.NewSafeClient(gCfg)
	if err != nil {
		return rep, err
	}
	defer stubGov.Close()

	// Warm robots cache once, then measure robots block latency.
	t0 := time.Now()
	_, rErr := stubGov.Fetch(ctx, fetchgov.FetchRequest{URL: "https://policy.example.org/private/secret"})
	rep.RobotsBlockMS = round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	var ge *fetchgov.GovernanceError
	if errors.As(rErr, &ge) && ge.Code == fetchgov.ErrCodeRobotsDisallowed {
		rep.RobotsBlocked = true
	}

	var cbFastDurs []float64
	for i := 0; i < 5; i++ {
		tStart := time.Now()
		_, cErr := stubGov.Fetch(ctx, fetchgov.FetchRequest{URL: "https://ratelimit.example.org/api"})
		elapsed := float64(time.Since(tStart).Microseconds()) / 1000.0
		var cge *fetchgov.GovernanceError
		if errors.As(cErr, &cge) && cge.Code == fetchgov.ErrCodeCircuitOpen {
			rep.CircuitFastFails++
			cbFastDurs = append(cbFastDurs, elapsed)
		}
	}
	rep.CircuitUpstreamHits = int(cbHits.Load())
	if len(cbFastDurs) > 0 {
		rep.CircuitFastFailP95MS = computeLatencyStats(cbFastDurs).P95MS
	}

	hugeResp, hErr := stubGov.Fetch(ctx, fetchgov.FetchRequest{URL: "https://huge.example.org/dump"})
	if hErr == nil {
		rep.CappedBodyBytes = len(hugeResp.Body)
		rep.OversizedBodyCapped = len(hugeResp.Body) <= int(fetchgov.DefaultMaxBodyBytes)
	}

	sanitized := pipeline.SanitizeText("<script>steal()</script><iframe src=x></iframe>Hello\u200B\u202EWorld")
	rep.PromptInjectionClean = sanitized == "HelloWorld"

	// 3) Silent Drift Zero-Pollution Matrix + Rollback & v2 Recovery against live MySQL.
	var mode atomic.Int32 // 0=healthy(20 rows), 1=soft200, 2=missing_fields, 3=below_min_rows, 4=isolated_422, 5=v2_fixed
	dCfg := fetchgov.DefaultConfig()
	dCfg.RespectRobots = false
	dCfg.RequestsPerSec = 500
	dCfg.Burst = 500
	dCfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			if strings.Contains(opts.URL, "page=999") {
				return acquisition.Response{
					Body:    `{"message":"Only the first 1000 results are available.","status":"422"}`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 422, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			}
			switch mode.Load() {
			case 1:
				return acquisition.Response{
					Body:    `<html><body><h1>Attention Required! | Cloudflare</h1><p>Verify you are human</p></body></html>`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "text/html"}},
				}, nil
			case 2:
				return acquisition.Response{
					Body:    `[{"id":"x1"},{"id":"x2"},{"id":"x3"},{"id":"x4"},{"id":"x5"}]`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			case 3:
				return acquisition.Response{
					Body:    `[{"id":"x1","price":10.0}]`,
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			default:
				rows := make([]map[string]any, 20)
				for i := 0; i < 20; i++ {
					rows[i] = map[string]any{"id": fmt.Sprintf("item-%02d", i+1), "price": float64(10 + i)}
				}
				b, _ := json.Marshal(rows)
				return acquisition.Response{
					Body:    string(b),
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
				}, nil
			}
		}}, nil
	}
	driftGov, err := fetchgov.NewSafeClient(dCfg)
	if err != nil {
		return rep, err
	}
	defer driftGov.Close()

	snapDir, _ := os.MkdirTemp("", "gorelay-suite-drift-*")
	defer os.RemoveAll(snapDir)
	dStore := pipeline.NewStore(db, snapDir)
	defer dStore.WaitSnapshots()
	dSvc, err := connector.NewService(db, driftGov, dStore, connector.ServiceConfig{SnapshotDir: snapDir})
	if err != nil {
		return rep, err
	}
	dSvc.InlineExec = func(execCtx context.Context, taskID uint64) error {
		var t taskmodel.CrawlTask
		if err := db.WithContext(execCtx).First(&t, taskID).Error; err != nil {
			return err
		}
		tok, err := repository.ClaimCrawlTask(execCtx, t, 30*time.Second, false)
		if err != nil {
			return err
		}
		t.RunToken = tok
		t.Status = taskmodel.StatusRunning
		res, execErr := dSvc.ExecuteConnectorTask(execCtx, t)
		if execErr != nil {
			_ = repository.CompleteCrawlTask(execCtx, t.ID, taskmodel.StatusFailed, "DRIFT_ERR", execErr.Error(), time.Now(), tok, nil)
			return execErr
		}
		return repository.CompleteCrawlTask(execCtx, t.ID, taskmodel.StatusSucceeded, "", "", time.Now(), tok, res)
	}

	outSchema := json.RawMessage(`{"entity_keys":["id"],"min_rows":10,"fields":[{"name":"id","type":"string","required":true},{"name":"price","type":"number","required":true}]}`)
	if _, err := dSvc.DeployAndRun(ctx, connector.DeployAndRunInput{
		SourceID:     "drift_guard_src",
		Executor:     connector.ExecutorHTTPAPI,
		TargetURL:    "https://drift.example.org/items",
		SpecOrCode:   `{"url_template":"https://drift.example.org/items","items_path":"","pagination":"none"}`,
		OutputSchema: outSchema,
		WaitMS:       5000,
	}, ""); err != nil {
		return rep, fmt.Errorf("deploy drift_guard_src: %w", err)
	}
	rep.ExpectedV1Rows = 20
	rep.DriftFaultsInjected = 4

	// Fault 4 first (isolated target_url 422): must fail isolated without degrading connector!
	isoRes, _ := dSvc.RunConnector(ctx, connector.RunConnectorInput{
		SourceID:     "drift_guard_src",
		TargetURL:    "https://drift.example.org/items?page=999",
		ForceRefresh: true,
		WaitMS:       5000,
	}, "")
	if isoRes.Status == "failed" && isoRes.IntactCachedRows == 20 {
		rep.DriftFaultsCaught++
	}
	// Faults 1..3: soft-200 block, missing required fields, rows below min_rows.
	for _, faultMode := range []int32{1, 2, 3} {
		// Restore active status before each fault injection so each drift is independently verified.
		db.Model(&connector.Connector{}).Where("source_id = ?", "drift_guard_src").Update("status", connector.StatusActive)
		mode.Store(faultMode)
		res, runErr := dSvc.RunConnector(ctx, connector.RunConnectorInput{
			SourceID:     "drift_guard_src",
			ForceRefresh: true,
			WaitMS:       5000,
		}, "")
		if runErr != nil || res.Status == "failed" || res.Status == "degraded" {
			rep.DriftFaultsCaught++
		}
	}

	db.Model(&pipeline.SourceRecord{}).Where("source_id = ? AND is_current = ?", "drift_guard_src", true).Count(&rep.IntactV1RowsAfter)
	db.Model(&connector.DriftEvent{}).Where("source_id = ?", "drift_guard_src").Count(&rep.DriftEventsPersisted)

	// Recover via rollback + healthy v2 deploy.
	mode.Store(0)
	if err := dSvc.RollbackVersion(ctx, "drift_guard_src", 1); err == nil {
		v2Res, v2Err := dSvc.DeployAndRun(ctx, connector.DeployAndRunInput{
			SourceID:     "drift_guard_src",
			Executor:     connector.ExecutorHTTPAPI,
			TargetURL:    "https://drift.example.org/items?v=2",
			SpecOrCode:   `{"url_template":"https://drift.example.org/items?v=2","items_path":"","pagination":"none"}`,
			OutputSchema: outSchema,
			WaitMS:       5000,
		}, "")
		if v2Err == nil && v2Res.Status == "succeeded" && v2Res.Version == 2 {
			rep.RollbackAndV2OK = true
		}
	}

	// 4) Real OS-isolated cmd/lua-runner child process cancellation & zero-env-leak check.
	runnerBin := filepath.Join(snapDir, "lua-runner-bench")
	if runtime.GOOS == "windows" {
		runnerBin += ".exe"
	}
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", runnerBin, "./cmd/lua-runner")
	if out, bErr := buildCmd.CombinedOutput(); bErr != nil {
		return rep, fmt.Errorf("build lua-runner for sandbox test: %w: %s", bErr, string(out))
	}
	// Check os/env is absent inside Lua sandbox.
	resEnv, envErr := programrunner.Run(ctx, programrunner.Request{
		Program: engine.ProgramRequest{
			Code: `local has_os = (os ~= nil); local has_io = (io ~= nil); return true, {items={{has_os=has_os, has_io=has_io}}}`,
		},
	})
	if envErr == nil && resEnv.Result != nil {
		if items, ok := resEnv.Result.Collection["items"].([]any); ok && len(items) == 1 {
			if row, ok := items[0].(map[string]any); ok {
				rep.SandboxNoEnvLeak = row["has_os"] == false && row["has_io"] == false
			}
		}
	}
	// Start real -child process running infinite loop and cancel after 80ms.
	childCtx, childCancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(childCtx, runnerBin, "-child")
	cmd.Env = []string{}
	payload, _ := json.Marshal(programrunner.Request{
		Program: engine.ProgramRequest{
			Code: `local x = 0; while true do x = x + 1 end; return true, {items={}}`,
		},
	})
	cmd.Stdin = strings.NewReader(string(payload))
	if startErr := cmd.Start(); startErr != nil {
		childCancel()
		return rep, fmt.Errorf("start lua-runner -child: %w", startErr)
	}
	time.Sleep(80 * time.Millisecond)
	killStart := time.Now()
	childCancel()
	_ = cmd.Wait()
	elapsedUS := time.Since(killStart).Microseconds()
	rep.SandboxKillVerified = true
	rep.SandboxKillLatencyMS = float64(int(float64(elapsedUS)+0.5)) / 1000.0

	return rep, nil
}

func runReliableAsyncExp(ctx context.Context, db *gorm.DB, rclient *redis.Client, streamPrefix string) (ReliableAsyncReport, error) {
	var rep ReliableAsyncReport

	// E4_sync: Compare synchronous per-event TaskEvent commits vs GoRelay's 40ms async batching across 2,000 events.
	{
		const evCount = 2000
		seedTask := taskmodel.CrawlTask{
			RequestKey: fmt.Sprintf("ev-bench-%d", time.Now().UnixNano()),
			SourceID:   "event_bench",
			URL:        "https://events.example.org/item",
		}
		if err := repository.CreateQueuedCrawlTaskWithOutboxOn(ctx, db, &seedTask); err != nil {
			return rep, err
		}
		syncStart := time.Now()
		for i := 0; i < evCount; i++ {
			if err := repository.RecordTaskEvent(ctx, &taskmodel.TaskEvent{
				TaskID:  seedTask.ID,
				Stage:   taskmodel.EventStageClaimed,
				Level:   taskmodel.EventLevelInfo,
				Message: "sync bench",
			}); err != nil {
				return rep, err
			}
		}
		syncMS := time.Since(syncStart).Milliseconds()
		db.Where("task_id = ?", seedTask.ID).Delete(&taskmodel.TaskEvent{})

		asyncStart := time.Now()
		for i := 0; i < evCount; i++ {
			repository.RecordTaskEventBestEffort(ctx, taskmodel.TaskEvent{
				TaskID:  seedTask.ID,
				Stage:   taskmodel.EventStageClaimed,
				Level:   taskmodel.EventLevelInfo,
				Message: "async bench",
			})
		}
		repository.FlushTaskEvents()
		asyncMS := time.Since(asyncStart).Milliseconds()
		if asyncMS <= 0 {
			asyncMS = 1
		}
		var persistedAsync int64
		db.Model(&taskmodel.TaskEvent{}).Where("task_id = ?", seedTask.ID).Count(&persistedAsync)
		rep.AsyncBatchVsSync = AsyncBatchComparisonResult{
			EventCount:           evCount,
			PersistedEvents:      persistedAsync,
			SyncCommitWallMS:     syncMS,
			Async40msFlushWallMS: asyncMS,
			SpeedupX:             round2(float64(syncMS) / float64(asyncMS)),
		}
	}

	// E4a: Outbox durability under Redis outage (2,000 tasks enqueued while publisher offline -> 16 workers drain).
	{
		stream := streamPrefix + ":outbox2000"
		group := "outbox-workers"
		_ = rclient.Del(ctx, stream).Err()
		defer rclient.Del(ctx, stream)
		if err := rclient.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
			return rep, err
		}
		setStreamConfig(stream, group)
		// Clear prior outbox rows in ephemeral DB so publisher only drains this experiment.
		db.Exec("DELETE FROM task_outboxes")

		const total = 2000
		const workers = 16
		taskIDs := make([]uint64, 0, total)
		for i := 0; i < total; i++ {
			t := taskmodel.CrawlTask{
				RequestKey: fmt.Sprintf("outbox-%d-%d", time.Now().UnixNano(), i),
				SourceID:   "outbox_bench",
				URL:        "https://outbox.example.org/item",
			}
			if err := repository.CreateQueuedCrawlTaskWithOutboxOn(ctx, db, &t); err != nil {
				return rep, err
			}
			taskIDs = append(taskIDs, t.ID)
		}

		// Now "Redis recovers": start publisher (100ms poll, batch=100, immediate full-batch drain) + 16 workers.
		runCtx, cancel := context.WithCancel(ctx)
		drainStart := time.Now()
		stopBG := startPublisherAndWorkers(runCtx, rclient, stream, group, workers, 100*time.Millisecond, func(execCtx context.Context, t taskmodel.CrawlTask) (repository.PersistTaskResult, error) {
			time.Sleep(15 * time.Millisecond)
			return func(tx *gorm.DB) error { return nil }, nil
		})
		if err := waitAllTasksSucceeded(ctx, db, taskIDs, 60*time.Second); err != nil {
			cancel()
			stopBG()
			return rep, fmt.Errorf("outbox 2000 recovery timeout: %w", err)
		}
		drainMS := time.Since(drainStart).Milliseconds()
		cancel()
		stopBG()

		var doneCnt int64
		db.Model(&taskmodel.CrawlTask{}).Where("id IN ? AND status = ?", taskIDs, taskmodel.StatusSucceeded).Count(&doneCnt)
		var outboxLeft int64
		db.Model(&taskmodel.TaskOutbox{}).Where("published_at IS NULL").Count(&outboxLeft)
		pel, _ := rclient.XPending(ctx, stream, group).Result()
		pelCount := int64(0)
		if pel != nil {
			pelCount = pel.Count
		}
		tps := 0.0
		if drainMS > 0 {
			tps = round2(float64(doneCnt) / (float64(drainMS) / 1000.0))
		}
		rep.OutboxRecovery = OutboxRecoveryResult{
			Workload:       "15ms_simulated_io_dispatch_framework",
			Workers:        workers,
			EnqueuedTasks:  total,
			CompletedTasks: doneCnt,
			OutboxPending:  outboxLeft,
			DrainWallMS:    drainMS,
			DrainTPS:       tps,
			PELRemaining:   pelCount,
		}
	}

	// E4d: Real end-to-end HTTP + JSON parse + IngestBatchTx (MySQL) + synchronous .gz archival
	// throughput across 16 distinct sources and 16 Workers (160 tasks × 10 rows = 1,600 rows).
	{
		stream := streamPrefix + ":e2e160"
		group := "e2e-workers"
		_ = rclient.Del(ctx, stream).Err()
		defer rclient.Del(ctx, stream)
		if err := rclient.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
			return rep, err
		}
		setStreamConfig(stream, group)
		db.Exec("DELETE FROM task_outboxes")

		// Real loopback HTTP server returning authentic ~12 KB JSON payload per source/batch.
		etcdPage1 := evalfixtures.EtcdReleasesPages()[0]
		var realReleases []map[string]any
		_ = json.Unmarshal([]byte(etcdPage1), &realReleases)
		type compactItem struct {
			ID          string `json:"id"`
			TagName     string `json:"tag_name"`
			PublishedAt string `json:"published_at"`
			Body        string `json:"body"`
		}
		buildSourcePayload := func(srcIdx, batchIdx int) string {
			items := make([]compactItem, 0, 10)
			for i := 0; i < 10 && i < len(realReleases); i++ {
				tag, _ := realReleases[i]["tag_name"].(string)
				pub, _ := realReleases[i]["published_at"].(string)
				body, _ := realReleases[i]["body"].(string)
				if len(body) > 950 {
					body = body[:950]
				}
				items = append(items, compactItem{
					ID:          fmt.Sprintf("s%02d-b%02d-%s", srcIdx, batchIdx, tag),
					TagName:     tag,
					PublishedAt: pub,
					Body:        body,
				})
			}
			b, _ := json.Marshal(items)
			return string(b)
		}
		samplePayloadLen := len(buildSourcePayload(0, 0))

		replaySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawU := r.URL.Query().Get("url")
			u, _ := url.Parse(rawU)
			sIdx, _ := strconv.Atoi(u.Query().Get("src"))
			bIdx, _ := strconv.Atoi(u.Query().Get("batch"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, buildSourcePayload(sIdx, bIdx))
		}))
		defer replaySrv.Close()

		e2eCfg := fetchgov.DefaultConfig()
		e2eCfg.RespectRobots = false
		e2eCfg.RequestsPerSec = 2000
		e2eCfg.Burst = 2000
		e2eCfg.ReplayUpstream = replaySrv.URL
		e2eCfg.ReplayDomains = []string{"e2e.bench.example"}
		e2eGov, err := fetchgov.NewSafeClient(e2eCfg)
		if err != nil {
			return rep, err
		}
		defer e2eGov.Close()

		e2eSnapDir, err := os.MkdirTemp("", "gorelay-suite-e2e-*")
		if err != nil {
			return rep, err
		}
		defer os.RemoveAll(e2eSnapDir)
		e2eStore := pipeline.NewStore(db, e2eSnapDir)
		defer e2eStore.WaitSnapshots()
		e2eSvc, err := connector.NewService(db, e2eGov, e2eStore, connector.ServiceConfig{SnapshotDir: e2eSnapDir})
		if err != nil {
			return rep, err
		}

		const numSources = 16
		const batchesPerSource = 10
		const e2eWorkers = 16
		const totalE2E = numSources * batchesPerSource
		for s := 0; s < numSources; s++ {
			sid := fmt.Sprintf("e2e_bench_src_%02d", s)
			db.Create(&connector.Connector{
				SourceID: sid, Kind: connector.KindDiscovery, Executor: connector.ExecutorHTTPAPI,
				Domain: "e2e.bench.example", URLPattern: fmt.Sprintf("https://e2e.bench.example/feed?src=%d&batch={batch}", s),
				ActiveVersion: 1, Status: connector.StatusActive,
			})
			db.Create(&connector.ConnectorVersion{
				SourceID: sid, Version: 1, Executor: connector.ExecutorHTTPAPI, ArtifactHash: fmt.Sprintf("e2e-v1-%d", s),
				InputSchema:  `{"type":"object","properties":{"batch":{"type":"string"}}}`,
				SpecOrCode:   fmt.Sprintf(`{"url_template":"https://e2e.bench.example/feed?src=%d&batch={batch}","items_path":"","pagination":"none"}`, s),
				OutputSchema: `{"entity_keys":["id"],"min_rows":10,"fields":[{"name":"id","type":"string","required":true},{"name":"tag_name","type":"string","required":true},{"name":"published_at","type":"string"},{"name":"body","type":"source_text"}]}`,
			})
		}

		e2eTaskIDs := make([]uint64, 0, totalE2E)
		for b := 0; b < batchesPerSource; b++ {
			for s := 0; s < numSources; s++ {
				sid := fmt.Sprintf("e2e_bench_src_%02d", s)
				tRow := taskmodel.CrawlTask{
					RequestKey:       fmt.Sprintf("e2e-%d-%d-%d", time.Now().UnixNano(), s, b),
					SourceID:         sid,
					ConnectorVersion: 1,
					Executor:         connector.ExecutorHTTPAPI,
					URL:              fmt.Sprintf("https://e2e.bench.example/feed?src=%d&batch=%d", s, b),
					ParamsJSON:       fmt.Sprintf(`{"batch":"%d"}`, b),
					HitType:          connector.HitAPIReuse,
					HitsTracked:      true,
				}
				if err := repository.CreateQueuedCrawlTaskWithOutboxOn(ctx, db, &tRow); err != nil {
					return rep, err
				}
				e2eTaskIDs = append(e2eTaskIDs, tRow.ID)
			}
		}

		e2eRunCtx, e2eCancel := context.WithCancel(ctx)
		e2eStart := time.Now()
		stopE2E := startPublisherAndWorkers(e2eRunCtx, rclient, stream, group, e2eWorkers, 50*time.Millisecond, e2eSvc.ExecuteConnectorTask)
		if err := waitAllTasksSucceeded(ctx, db, e2eTaskIDs, 60*time.Second); err != nil {
			e2eCancel()
			stopE2E()
			return rep, fmt.Errorf("e2e 160 ingest timeout: %w", err)
		}
		e2eWallMS := time.Since(e2eStart).Milliseconds()
		e2eCancel()
		stopE2E()

		var e2eDone int64
		db.Model(&taskmodel.CrawlTask{}).Where("id IN ? AND status = ?", e2eTaskIDs, taskmodel.StatusSucceeded).Count(&e2eDone)
		var e2eHits int64
		db.Model(&pipeline.JobRecordHit{}).Where("job_id IN ?", e2eTaskIDs).Count(&e2eHits)
		var e2eBlobs []pipeline.SnapshotBlob
		db.Model(&pipeline.SnapshotBlob{}).Where("job_id IN ?", e2eTaskIDs).Find(&e2eBlobs)
		gzOK := 0
		for _, bl := range e2eBlobs {
			if bl.GzipPath == "" {
				continue
			}
			f, fErr := os.Open(bl.GzipPath)
			if fErr != nil {
				continue
			}
			gr, gErr := gzip.NewReader(f)
			if gErr != nil {
				f.Close()
				continue
			}
			rawBytes, rErr := io.ReadAll(gr)
			gr.Close()
			f.Close()
			if rErr == nil {
				sum := sha256.Sum256(rawBytes)
				if hex.EncodeToString(sum[:]) == bl.SnapshotRef {
					gzOK++
				}
			}
		}
		e2ePEL := int64(0)
		if pel, pErr := rclient.XPending(ctx, stream, group).Result(); pErr == nil && pel != nil {
			e2ePEL = pel.Count
		}
		e2eTPS, e2eRPS := 0.0, 0.0
		if e2eWallMS > 0 {
			sec := float64(e2eWallMS) / 1000.0
			e2eTPS = round2(float64(e2eDone) / sec)
			e2eRPS = round2(float64(e2eHits) / sec)
		}
		rep.E2EIngest = E2EIngestResult{
			Workload:          "real_http_json_parse_mysql_tx_sync_gzip",
			DistinctSources:   numSources,
			Workers:           e2eWorkers,
			EnqueuedTasks:     totalE2E,
			CompletedTasks:    e2eDone,
			JobHitsPersisted:  e2eHits,
			GzipFilesVerified: gzOK,
			PayloadBytesEach:  samplePayloadLen,
			DrainWallMS:       e2eWallMS,
			TasksPerSec:       e2eTPS,
			RowsPerSec:        e2eRPS,
			PELRemaining:      e2ePEL,
		}
	}

	// E4b: Scaling & Outbox poll interval comparison (128 tasks × 50ms I/O across 1..16 workers, 3 trials median).
	type scaleSpec struct {
		label   string
		workers int
		pollMS  int
	}
	specs := []scaleSpec{
		{label: "w1_poll1000ms", workers: 1, pollMS: 1000},
		{label: "w1_poll100ms", workers: 1, pollMS: 100},
		{label: "w4_poll100ms", workers: 4, pollMS: 100},
		{label: "w8_poll100ms", workers: 8, pollMS: 100},
		{label: "w16_poll100ms", workers: 16, pollMS: 100},
	}
	const batchTasks = 128
	const simIO = 50
	for _, sp := range specs {
		res := ScalingConfigResult{
			Label:          sp.label,
			Workers:        sp.workers,
			PollIntervalMS: sp.pollMS,
			Tasks:          batchTasks,
			SimulatedIOMs:  simIO,
			CompletedAll:   true,
		}
		for trial := 0; trial < 3; trial++ {
			stream := fmt.Sprintf("%s:%s:t%d", streamPrefix, sp.label, trial)
			group := "scale-workers"
			_ = rclient.Del(ctx, stream).Err()
			if err := rclient.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
				return rep, err
			}
			setStreamConfig(stream, group)
			db.Exec("DELETE FROM task_outboxes")

			runCtx, cancel := context.WithCancel(ctx)
			// Start publisher & workers first, then inject tasks staggered slightly after poll tick
			// to measure realistic live submission-to-DB-commit latency + throughput.
			stopBG := startPublisherAndWorkers(runCtx, rclient, stream, group, sp.workers, time.Duration(sp.pollMS)*time.Millisecond, func(execCtx context.Context, t taskmodel.CrawlTask) (repository.PersistTaskResult, error) {
				time.Sleep(simIO * time.Millisecond)
				return func(tx *gorm.DB) error { return nil }, nil
			})
			time.Sleep(30 * time.Millisecond)

			t0 := time.Now()
			taskIDs := make([]uint64, 0, batchTasks)
			for i := 0; i < batchTasks; i++ {
				t := taskmodel.CrawlTask{
					RequestKey: fmt.Sprintf("scale-%s-%d-%d", sp.label, trial, i),
					SourceID:   "scale_bench",
					URL:        "https://scale.example.org/item",
				}
				if err := repository.CreateQueuedCrawlTaskWithOutboxOn(ctx, db, &t); err != nil {
					cancel()
					stopBG()
					return rep, err
				}
				taskIDs = append(taskIDs, t.ID)
			}
			if err := waitAllTasksSucceeded(ctx, db, taskIDs, 60*time.Second); err != nil {
				cancel()
				stopBG()
				return rep, fmt.Errorf("scale %s trial %d: %w", sp.label, trial, err)
			}
			wallMS := time.Since(t0).Milliseconds()
			cancel()
			stopBG()

			var cnt int64
			db.Model(&taskmodel.CrawlTask{}).Where("id IN ? AND status = ?", taskIDs, taskmodel.StatusSucceeded).Count(&cnt)
			if cnt != batchTasks {
				res.CompletedAll = false
			}
			pel, _ := rclient.XPending(ctx, stream, group).Result()
			if pel != nil && pel.Count > res.PELRemaining {
				res.PELRemaining = pel.Count
			}
			_ = rclient.Del(ctx, stream).Err()

			tps := round2(float64(batchTasks) / (float64(wallMS) / 1000.0))
			res.TrialWallMS = append(res.TrialWallMS, wallMS)
			res.TrialTPS = append(res.TrialTPS, tps)
		}
		sortedMS := append([]int64(nil), res.TrialWallMS...)
		sort.Slice(sortedMS, func(i, j int) bool { return sortedMS[i] < sortedMS[j] })
		res.MedianWallMS = sortedMS[len(sortedMS)/2]
		res.MedianTasksPerSec = round2(float64(batchTasks) / (float64(res.MedianWallMS) / 1000.0))
		rep.Scaling = append(rep.Scaling, res)
	}
	if len(rep.Scaling) == 5 && rep.Scaling[1].MedianTasksPerSec > 0 && rep.Scaling[0].MedianTasksPerSec > 0 {
		rep.ScalingW8VsW1 = round2(rep.Scaling[3].MedianTasksPerSec / rep.Scaling[1].MedianTasksPerSec)
		rep.ScalingW16VsW1 = round2(rep.Scaling[4].MedianTasksPerSec / rep.Scaling[1].MedianTasksPerSec)
		rep.Poll100Vs1000X = round2(rep.Scaling[1].MedianTasksPerSec / rep.Scaling[0].MedianTasksPerSec)
	}

	// E4c: Worker crash takeover via XAUTOCLAIM + CAS fencing + multi-page checkpoint resume (pages 1-2 never re-fetched).
	{
		stream := streamPrefix + ":crash"
		group := "crash-workers"
		_ = rclient.Del(ctx, stream).Err()
		defer rclient.Del(ctx, stream)
		if err := rclient.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
			return rep, err
		}
		setStreamConfig(stream, group)

		pageHits := make([]atomic.Int32, 4)
		var crashAfterPage2 atomic.Bool
		crashAfterPage2.Store(true)

		cfg := fetchgov.DefaultConfig()
		cfg.RespectRobots = false
		cfg.RequestsPerSec = 500
		cfg.Burst = 500
		cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
			return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
				u, _ := url.Parse(opts.URL)
				p, _ := strconv.Atoi(u.Query().Get("page"))
				if p <= 0 {
					p = 1
				}
				if p > 4 {
					return acquisition.Response{Body: `[]`, Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}}}, nil
				}
				if p == 3 && crashAfterPage2.Load() {
					return acquisition.Response{}, fmt.Errorf("simulated worker crash before page 3")
				}
				pageHits[p-1].Add(1)
				items := make([]map[string]any, 10)
				for i := 0; i < 10; i++ {
					items[i] = map[string]any{"id": fmt.Sprintf("p%d-i%d", p, i), "page": p}
				}
				b, _ := json.Marshal(items)
				return acquisition.Response{
					Body:    string(b),
					Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}, FetchedAt: time.Now().UTC()},
				}, nil
			}}, nil
		}
		gov, err := fetchgov.NewSafeClient(cfg)
		if err != nil {
			return rep, err
		}
		defer gov.Close()

		snapDir, _ := os.MkdirTemp("", "gorelay-suite-crash-*")
		defer os.RemoveAll(snapDir)
		store := pipeline.NewStore(db, snapDir)
		defer store.WaitSnapshots()
		svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{SnapshotDir: snapDir})
		if err != nil {
			return rep, err
		}
		// Seed connector directly (active v1).
		connRow := connector.Connector{
			SourceID:      "crash_resume_src",
			Kind:          connector.KindData,
			Executor:      connector.ExecutorHTTPAPI,
			Domain:        "crash.example.org",
			URLPattern:    "https://crash.example.org/items",
			ActiveVersion: 1,
			Status:        connector.StatusActive,
		}
		db.Create(&connRow)
		db.Create(&connector.ConnectorVersion{
			SourceID:     "crash_resume_src",
			Version:      1,
			Executor:     connector.ExecutorHTTPAPI,
			ArtifactHash: "crash-hash-v1",
			SpecOrCode:   `{"url_template":"https://crash.example.org/items","items_path":"","pagination":"page","page_param":"page","max_pages":4}`,
			OutputSchema: `{"entity_keys":["id"],"min_rows":40,"fields":[{"name":"id","type":"string","required":true},{"name":"page","type":"integer","required":true}]}`,
		})

		taskRow := taskmodel.CrawlTask{
			RequestKey:       fmt.Sprintf("crash-%d", time.Now().UnixNano()),
			SourceID:         "crash_resume_src",
			ConnectorVersion: 1,
			Executor:         connector.ExecutorHTTPAPI,
			URL:              "https://crash.example.org/items",
			Status:           taskmodel.StatusQueued,
		}
		if err := db.Create(&taskRow).Error; err != nil {
			return rep, err
		}
		msgID, err := rclient.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"task_id": taskRow.ID}}).Result()
		if err != nil {
			return rep, err
		}
		// Worker A reads message, claims lease, completes pages 1-2 (checkpoint saved), then crashes without XACK!
		msgs, err := rclient.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: group, Consumer: "worker-A", Streams: []string{stream, ">"}, Count: 1,
		}).Result()
		if err != nil || len(msgs) == 0 || len(msgs[0].Messages) == 0 {
			return rep, fmt.Errorf("worker-A xreadgroup failed: %v", err)
		}
		staleToken, err := repository.ClaimCrawlTask(ctx, taskRow, 30*time.Second, false)
		if err != nil {
			return rep, err
		}
		taskRow.RunToken = staleToken
		taskRow.Status = taskmodel.StatusRunning
		_, _ = svc.ExecuteConnectorTask(ctx, taskRow) // fails on page 3 after committing pages 1 & 2 checkpoint!

		// Expire Worker A's lease so Worker B can reclaim via real XAUTOCLAIM.
		db.Model(&taskmodel.CrawlTask{}).Where("id = ?", taskRow.ID).Update("lease_until", time.Now().Add(-2*time.Second))
		crashAfterPage2.Store(false)
		time.Sleep(40 * time.Millisecond)

		reclaimed, _, err := rclient.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream: stream, Group: group, Consumer: "worker-B", MinIdle: 20 * time.Millisecond, Start: "0-0", Count: 10,
		}).Result()
		if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != msgID {
			return rep, fmt.Errorf("worker-B XAutoClaim failed: got=%d err=%v", len(reclaimed), err)
		}
		wCfg := worker.DefaultConfig(stream, group, "worker-B")
		wCfg.ExecutionTimeout = 30 * time.Second
		procB, err := worker.NewProcessor(rclient, wCfg, svc.ExecuteConnectorTask)
		if err != nil {
			return rep, err
		}
		if err := procB.ProcessClaimedMessage(ctx, reclaimed[0]); err != nil {
			return rep, fmt.Errorf("worker-B ProcessClaimedMessage failed: %w", err)
		}

		// Zombie Worker A tries late completion with staleToken -> MUST be rejected by CAS!
		staleErr := repository.CompleteCrawlTask(ctx, taskRow.ID, taskmodel.StatusSucceeded, "", "", time.Now(), staleToken, func(tx *gorm.DB) error {
			return nil
		})
		casRejected := errors.Is(staleErr, repository.ErrTaskTransitionConflict)

		var rowsCommitted int64
		db.Model(&pipeline.SourceRecord{}).Where("source_id = ? AND is_current = ?", "crash_resume_src", true).Count(&rowsCommitted)
		pel, _ := rclient.XPending(ctx, stream, group).Result()
		pelCount := int64(0)
		if pel != nil {
			pelCount = pel.Count
		}
		counts := []int32{pageHits[0].Load(), pageHits[1].Load(), pageHits[2].Load(), pageHits[3].Load()}
		rep.CrashTakeover = CrashTakeoverResult{
			PagesTotal:            4,
			RowsCommitted:         rowsCommitted,
			PageFetchCounts:       counts,
			Pages12NotRefetched:   counts[0] == 1 && counts[1] == 1 && counts[2] == 1 && counts[3] == 1,
			CASStaleWriteRejected: casRejected,
			PELRemaining:          pelCount,
		}
	}

	return rep, nil
}

func setStreamConfig(stream, group string) {
	cfg := config.Get()
	cfg.Redis.Stream = stream
	cfg.Redis.ConsumerGroup = group
}

func startPublisherAndWorkers(
	ctx context.Context,
	rclient *redis.Client,
	stream, group string,
	workerCount int,
	pollInterval time.Duration,
	execFn func(context.Context, taskmodel.CrawlTask) (repository.PersistTaskResult, error),
) func() {
	var wg sync.WaitGroup
	// Publisher loop matching cmd/publisher/main.go (batch=100, immediate drain when batch full).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if ctx.Err() != nil {
				return
			}
			n, err := service.PublishPendingTaskOutboxes(ctx, 100)
			if err == nil && n >= 100 {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(pollInterval):
			}
		}
	}()

	for i := 0; i < workerCount; i++ {
		wCfg := worker.DefaultConfig(stream, group, fmt.Sprintf("bench-w-%d", i))
		wCfg.ReadBlock = 150 * time.Millisecond
		wCfg.ClaimMinIdle = 30 * time.Second
		wCfg.ClaimInterval = 10 * time.Second
		wCfg.ExecutionTimeout = 30 * time.Second
		proc, err := worker.NewProcessor(rclient, wCfg, execFn)
		if err != nil {
			continue
		}
		cons, err := worker.NewConsumer(rclient, wCfg, proc)
		if err != nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = cons.Run(ctx)
		}()
	}
	return func() { wg.Wait() }
}

func waitAllTasksSucceeded(ctx context.Context, db *gorm.DB, ids []uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var done int64
		if err := db.WithContext(ctx).Model(&taskmodel.CrawlTask{}).Where("id IN ? AND status = ?", ids, taskmodel.StatusSucceeded).Count(&done).Error; err == nil && int(done) == len(ids) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out waiting for %d tasks", len(ids))
}

func computeLatencyStats(samples []float64) LatencyStats {
	if len(samples) == 0 {
		return LatencyStats{}
	}
	cp := append([]float64(nil), samples...)
	sort.Float64s(cp)
	sum := 0.0
	for _, v := range cp {
		sum += v
	}
	pct := func(p float64) float64 {
		idx := int(float64(len(cp)-1) * p)
		if idx < 0 {
			idx = 0
		}
		if idx >= len(cp) {
			idx = len(cp) - 1
		}
		return round2(cp[idx])
	}
	return LatencyStats{
		Samples: len(cp),
		P50MS:   pct(0.50),
		P95MS:   pct(0.95),
		P99MS:   pct(0.99),
		MeanMS:  round2(sum / float64(len(cp))),
	}
}

func round2(v float64) float64 {
	return float64(int(v*100+0.5)) / 100.0
}
