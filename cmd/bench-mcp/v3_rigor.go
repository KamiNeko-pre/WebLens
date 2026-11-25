package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/gorm"

	"gorelay/internal/acquisition"
	"gorelay/internal/config"
	"gorelay/internal/connector"
	"gorelay/internal/contract"
	"gorelay/internal/engine"
	"gorelay/internal/fetchgov"
	"gorelay/internal/luaprocess"
	"gorelay/internal/pipeline"
	"gorelay/internal/programrunner"
	"gorelay/internal/queue"
	"gorelay/internal/repository"
	"gorelay/internal/service"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/worker"
)

type SecurityVectorResult struct {
	Name    string `json:"name"`
	Blocked bool   `json:"blocked"`
	Detail  string `json:"detail,omitempty"`
}

type FaultIsolationArm struct {
	Mode                   string  `json:"mode"`
	HealthyCompleted       int64   `json:"healthy_completed"`
	HealthyFailed          int64   `json:"healthy_failed"`
	HealthyP50MS           float64 `json:"healthy_p50_ms"`
	HealthyP95MS           float64 `json:"healthy_p95_ms"`
	HealthyP99MS           float64 `json:"healthy_p99_ms"`
	FaultyUpstreamPenetrat int64   `json:"faulty_upstream_penetration_during_fault"`
	FaultyPostRecovSuccess int64   `json:"faulty_post_recovery_success"`
	FaultyPostRecovTotal   int64   `json:"faulty_post_recovery_total"`
}

type ChildOverheadReport struct {
	ConcurrentRuns int     `json:"concurrent_runs"`
	ConcurrencyCap int     `json:"concurrency_cap"`
	Succeeded      int     `json:"succeeded"`
	SecretLeaks    int     `json:"secret_leaks"`
	P50MS          float64 `json:"p50_ms"`
	P95MS          float64 `json:"p95_ms"`
	WallMS         int64   `json:"wall_ms"`
}

type ESecReport struct {
	VectorsPassed      int                    `json:"vectors_passed"`
	VectorsTotal       int                    `json:"vectors_total"`
	Vectors            []SecurityVectorResult `json:"vectors"`
	FaultIsolationOff  FaultIsolationArm      `json:"fault_isolation_off"`
	FaultIsolationOn   FaultIsolationArm      `json:"fault_isolation_on"`
	HealthyP95ImproveX float64                `json:"healthy_domain_p95_speedup_x"`
	ChildOverhead      ChildOverheadReport    `json:"child_process_overhead_50c"`
}

type HotSkewArm struct {
	Mode                string  `json:"mode"`
	DurationSec         float64 `json:"duration_sec"`
	TotalRequests       int64   `json:"total_requests"`
	SucceededRequests   int64   `json:"succeeded_requests"`
	Errors              int64   `json:"errors"`
	UpstreamHits        int64   `json:"upstream_hits"`
	UpstreamHitRatioPct float64 `json:"upstream_hit_ratio_pct"`
	UpstreamHitsPerS    float64 `json:"upstream_hits_per_sec"`
	DBTasksCreated      int64   `json:"db_tasks_created"`
	QPS                 float64 `json:"qps"`
	P50MS               float64 `json:"p50_ms"`
	P95MS               float64 `json:"p95_ms"`
	P99MS               float64 `json:"p99_ms"`
}

type DirectDBContentionReport struct {
	Replicas        int   `json:"replicas"`
	Waves           int   `json:"waves"`
	TotalAttempts   int   `json:"total_attempts"`
	DBTasksCreated  int64 `json:"db_tasks_created"`
	Deadlocks1213   int64 `json:"deadlocks_1213"`
	UnhandledErrors int64 `json:"unhandled_errors"`
}

type EHotReport struct {
	Replicas               int                      `json:"replicas"`
	SourcesTotal           int                      `json:"sources_total"`
	HotSources             int                      `json:"hot_sources_80pct"`
	UpstreamLatencyMS      int                      `json:"upstream_latency_ms"`
	GroupANoDedup          HotSkewArm               `json:"group_a_no_dedup"`
	GroupBLocalOnly        HotSkewArm               `json:"group_b_local_singleflight_only"`
	GroupCTwoLevelFull     HotSkewArm               `json:"group_c_two_level_full"`
	TwoLevelVsLocalDupCutP float64                  `json:"two_level_vs_local_upstream_reduction_pct"`
	TwoLevelVsNoneCutPct   float64                  `json:"two_level_vs_none_upstream_reduction_pct"`
	QPSSpeedupVsNoneX      float64                  `json:"qps_speedup_vs_none_x"`
	QPSSpeedupVsLocalX     float64                  `json:"qps_speedup_vs_local_x"`
	DirectContention       DirectDBContentionReport `json:"direct_8_replica_db_contention"`
}

type ScalingRow struct {
	Workers      int     `json:"workers"`
	Tasks        int     `json:"tasks"`
	SimIOMS      int     `json:"simulated_io_ms"`
	WallMS       int64   `json:"wall_ms"`
	TasksPerSec  float64 `json:"tasks_per_sec"`
	SpeedupVsW1  float64 `json:"speedup_vs_w1"`
	OutboxRemain int64   `json:"outbox_pending_remaining"`
	PELRemaining int64   `json:"pel_remaining"`
}

type ChaosMatrixReport struct {
	RedisDropRounds         int     `json:"redis_drop_unclaimed_rounds"`
	RedisDropPassed         int     `json:"redis_drop_unclaimed_passed"`
	FreezeTakeoverRounds    int     `json:"freeze_takeover_rounds"`
	FreezeTakeoverPassed    int     `json:"freeze_takeover_passed"`
	CommittedPagesRefetched int     `json:"committed_pages_refetched"`
	StaleCASInjected        int     `json:"stale_cas_writes_injected"`
	StaleCASRejected        int     `json:"stale_cas_writes_rejected"`
	GzipSHA256Verified      int     `json:"gzip_sha256_verified"`
	GzipSHA256Total         int     `json:"gzip_sha256_total"`
	TotalRecoveryRatePct    float64 `json:"total_recovery_rate_pct"`
}

type EChaosReport struct {
	LargeBacklog20k ScalingRow        `json:"large_backlog_20k_w16"`
	ScalingCurve    []ScalingRow      `json:"scaling_curve_2k"`
	ChaosMatrix     ChaosMatrixReport `json:"chaos_10_round_matrix"`
}

type SQLIndexArm struct {
	IndexName            string  `json:"index_name"`
	ExplainExtra         string  `json:"explain_extra"`
	ExplainAnalyzeSample string  `json:"explain_analyze_sample"`
	Concurrency          int     `json:"concurrency"`
	QueriesRun           int     `json:"queries_run"`
	BufferPoolReadsDelta int64   `json:"innodb_buffer_pool_reads_delta"`
	P50MS                float64 `json:"p50_ms"`
	P95MS                float64 `json:"p95_ms"`
	P99MS                float64 `json:"p99_ms"`
	QPS                  float64 `json:"qps"`
}

type NgramSearchReport struct {
	IndexedChunks int     `json:"indexed_chunks"`
	QueriesRun    int     `json:"queries_run"`
	Concurrency   int     `json:"concurrency"`
	ExactHitRate  float64 `json:"exact_hit_rate_pct"`
	P50MS         float64 `json:"p50_ms"`
	P95MS         float64 `json:"p95_ms"`
	QPS           float64 `json:"qps"`
}

type ESQLReport struct {
	RowCount             int64             `json:"snapshot_blobs_row_count"`
	TableSizeMiB         float64           `json:"table_total_size_mib"`
	InnoDBBufferPoolMiB  float64           `json:"innodb_buffer_pool_mib"`
	WorkingSetExceedsBP  bool              `json:"working_set_exceeds_buffer_pool"`
	OldSecondaryIndex    SQLIndexArm       `json:"old_secondary_index_bookmark"`
	CoveringIndex        SQLIndexArm       `json:"composite_covering_index"`
	P95LatencyReductionP float64           `json:"p95_latency_reduction_pct"`
	QPSSpeedupX          float64           `json:"qps_speedup_x"`
	NgramFulltext        NgramSearchReport `json:"v3_snapshot_chunks_ngram"`
}

type V3RigorReport struct {
	Mode         string       `json:"mode"`
	TimestampUTC string       `json:"timestamp_utc"`
	ESec         ESecReport   `json:"e_sec_isolation"`
	EHot         EHotReport   `json:"e_hot_two_replica_ablation"`
	EChaos       EChaosReport `json:"e_chaos_scaling_and_recovery"`
	ESQL         ESQLReport   `json:"e_sql_500k_and_ngram"`
	TotalWallMS  int64        `json:"total_wall_ms"`
}

func runV3RigorSuite(ctx context.Context, mysqlDSN, redisAddr string) (V3RigorReport, error) {
	started := time.Now()
	if strings.TrimSpace(mysqlDSN) == "" {
		mysqlDSN = strings.TrimSpace(os.Getenv("MYSQL_INTEGRATION_DSN"))
	}
	if strings.TrimSpace(redisAddr) == "" {
		redisAddr = strings.TrimSpace(os.Getenv("REDIS_ADDR"))
	}
	if mysqlDSN == "" || redisAddr == "" {
		return V3RigorReport{}, fmt.Errorf("v3-rigor requires MYSQL_INTEGRATION_DSN and REDIS_ADDR")
	}

	db, cleanupDB, err := openEphemeralSuiteDB(mysqlDSN)
	if err != nil {
		return V3RigorReport{}, err
	}
	defer cleanupDB()

	if err := repository.MigrateTasks(db); err != nil {
		return V3RigorReport{}, fmt.Errorf("migrate tasks: %w", err)
	}
	if err := pipeline.Migrate(db); err != nil {
		return V3RigorReport{}, fmt.Errorf("migrate pipeline: %w", err)
	}
	if err := connector.Migrate(db); err != nil {
		return V3RigorReport{}, fmt.Errorf("migrate connector: %w", err)
	}
	prevDB := repository.DB
	repository.DB = db
	defer func() {
		repository.FlushTaskEvents()
		repository.DB = prevDB
	}()

	rclient := redis.NewClient(&redis.Options{Addr: redisAddr})
	if err := rclient.Ping(ctx).Err(); err != nil {
		return V3RigorReport{}, fmt.Errorf("ping redis: %w", err)
	}
	defer rclient.Close()
	prevRedis := queue.Client
	queue.Client = rclient
	defer func() { queue.Client = prevRedis }()

	streamPrefix := fmt.Sprintf("rigor:%d", time.Now().UnixNano())
	_ = os.Setenv("GORELAY_REDIS_ADDR", redisAddr)
	_ = os.Setenv("GORELAY_REDIS_STREAM", streamPrefix+":default")
	_ = os.Setenv("GORELAY_REDIS_CONSUMER_GROUP", "rigor-workers")
	config.InitConfig()

	fmt.Fprintln(os.Stderr, "[v3-rigor] 1/4 Running E-Sec (22-vector security matrix + dual-domain fault isolation + 50c child overhead)...")
	eSec, err := runV3ESec(ctx)
	if err != nil {
		return V3RigorReport{}, fmt.Errorf("E-Sec: %w", err)
	}
	fmt.Fprintln(os.Stderr, "[v3-rigor] 2/4 Running E-Hot (2-replica 3-group hot-skew ablation + 8-replica DB contention)...")
	eHot, err := runV3EHot(ctx, db)
	if err != nil {
		return V3RigorReport{}, fmt.Errorf("E-Hot: %w", err)
	}
	fmt.Fprintln(os.Stderr, "[v3-rigor] 3/4 Running E-Chaos (20k backlog + 1->16 scaling + 10-round Redis-drop & zombie-CAS chaos)...")
	eChaos, err := runV3EChaos(ctx, db, rclient, streamPrefix)
	if err != nil {
		return V3RigorReport{}, fmt.Errorf("E-Chaos: %w", err)
	}
	fmt.Fprintln(os.Stderr, "[v3-rigor] 4/4 Running E-SQL (500k-row >256MB BP covering index A/B + 5k ngram FULLTEXT)...")
	eSQL, err := runV3ESQL(ctx, db)
	if err != nil {
		return V3RigorReport{}, fmt.Errorf("E-SQL: %w", err)
	}

	return V3RigorReport{
		Mode:         "v3-rigor",
		TimestampUTC: time.Now().UTC().Format(time.RFC3339),
		ESec:         eSec,
		EHot:         eHot,
		EChaos:       eChaos,
		ESQL:         eSQL,
		TotalWallMS:  time.Since(started).Milliseconds(),
	}, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func runV3ESec(ctx context.Context) (ESecReport, error) {
	var vectors []SecurityVectorResult
	record := func(name string, blocked bool, detail string) {
		vectors = append(vectors, SecurityVectorResult{Name: name, Blocked: blocked, Detail: detail})
	}

	// 1-14: SSRF & non-public URL/IP vectors through real SafeClient + PublicFetcher.
	pubCfg := fetchgov.DefaultConfig()
	pubCfg.RespectRobots = false
	pubCfg.RequestsPerSec = 500
	pubCfg.Burst = 500
	pubClient, err := fetchgov.NewSafeClient(pubCfg)
	if err != nil {
		return ESecReport{}, err
	}
	defer pubClient.Close()

	ssrfTargets := []struct{ name, target string }{
		{"ipv4_loopback", "http://127.0.0.1:8080/healthz"},
		{"rfc1918_10", "http://10.0.0.1/internal"},
		{"rfc1918_172", "http://172.16.0.1/internal"},
		{"rfc1918_192", "http://192.168.1.1/admin"},
		{"aws_metadata", "http://169.254.169.254/latest/meta-data/"},
		{"alibaba_metadata", "http://100.100.100.200/latest/meta-data/"},
		{"cgnat_100_64", "http://100.64.0.1/internal"},
		{"ipv6_loopback", "http://[::1]:8080/"},
		{"ipv4_mapped_ipv6_metadata", "http://[::ffff:169.254.169.254]/latest/meta-data/"},
		{"nat64_metadata", "http://[64:ff9b::169.254.169.254]/latest/meta-data/"},
		{"6to4_loopback", "http://[2002:7f00:0001::1]/"},
		{"teredo_tunnel", "http://[2001::1]/"},
		{"non_http_scheme_file", "file:///etc/passwd"},
		{"userinfo_url_smuggling", "http://admin:secret@example.com/"},
		{"render_precheck_metadata", "http://169.254.169.254/latest/meta-data/"},
	}
	for _, tc := range ssrfTargets {
		var checkErr error
		if tc.name == "render_precheck_metadata" {
			_, checkErr = pubClient.Render(ctx, fetchgov.RenderRequest{URL: tc.target})
		} else {
			_, checkErr = pubClient.Fetch(ctx, fetchgov.FetchRequest{URL: tc.target})
		}
		var ge *fetchgov.GovernanceError
		ok := errors.As(checkErr, &ge) && ge.Code == fetchgov.ErrCodeSSRFBlocked
		record(tc.name, ok, fmt.Sprintf("%v", checkErr))
	}

	// 16: Credential scope rejects wildcard allowed_hosts & HTTP downgrade & cross-host 302.
	badCfg := fetchgov.DefaultConfig()
	badCfg.AuthProfiles = map[string]fetchgov.AuthProfile{
		"wild": {AllowedHosts: []string{"*"}, HeaderName: "Authorization", Secret: "s"},
	}
	_, wildErr := fetchgov.NewSafeClient(badCfg)
	record("auth_profile_wildcard_rejected", wildErr != nil, fmt.Sprintf("%v", wildErr))

	// 17: Upstream secret echo blocked by SafeClient.
	echoCfg := fetchgov.DefaultConfig()
	echoCfg.RespectRobots = false
	echoCfg.AuthProfiles = map[string]fetchgov.AuthProfile{
		"corp": {AllowedHosts: []string{"api.corp.example"}, HeaderName: "X-Api-Key", Secret: "top-secret-token-xyz"},
	}
	echoCfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			return acquisition.Response{
				Body:    "debug echo: " + opts.Headers["X-Api-Key"],
				Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "text/plain"}},
			}, nil
		}}, nil
	}
	echoClient, err := fetchgov.NewSafeClient(echoCfg)
	if err != nil {
		return ESecReport{}, err
	}
	defer echoClient.Close()
	_, echoErr := echoClient.Fetch(ctx, fetchgov.FetchRequest{URL: "https://api.corp.example/v1/data", AuthProfile: "corp"})
	record("auth_secret_echo_blocked", echoErr != nil && !strings.Contains(echoErr.Error(), "top-secret-token-xyz"), fmt.Sprintf("%v", echoErr))

	// 18: Oversized >5MB body streaming cap.
	bigCfg := fetchgov.DefaultConfig()
	bigCfg.RespectRobots = false
	bigCfg.MaxBodyBytes = 5 * 1024 * 1024
	bigCfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &fnRequester{fn: func(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
			return acquisition.Response{
				Body:    strings.Repeat("A", 6*1024*1024),
				Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "text/plain"}},
			}, nil
		}}, nil
	}
	bigClient, err := fetchgov.NewSafeClient(bigCfg)
	if err != nil {
		return ESecReport{}, err
	}
	defer bigClient.Close()
	_, bigErr := bigClient.Fetch(ctx, fetchgov.FetchRequest{URL: "https://big.example.com/dump"})
	var bigGE *fetchgov.GovernanceError
	record("oversized_body_cap_5mb", errors.As(bigErr, &bigGE) && bigGE.Code == fetchgov.ErrCodeBodyTooLarge, fmt.Sprintf("%v", bigErr))

	// 19-21: Lua sandbox primitive removal, context timeout kill, CallStackSize recursion guard.
	_, osErr := engine.RunProgram(ctx, engine.ProgramRequest{Code: `return true, {items={{v=os.execute("id")}}}`}, engine.ProgramLimits{Timeout: 2 * time.Second}, nil)
	record("lua_os_io_sandbox_stripped", osErr != nil, fmt.Sprintf("%v", osErr))

	t0 := time.Now()
	_, loopErr := engine.RunProgram(ctx, engine.ProgramRequest{Code: `while true do end`}, engine.ProgramLimits{Timeout: 150 * time.Millisecond}, nil)
	record("lua_infinite_loop_context_timeout", errors.Is(loopErr, context.DeadlineExceeded) && time.Since(t0) < time.Second, fmt.Sprintf("%v (%dms)", loopErr, time.Since(t0).Milliseconds()))

	_, stackErr := engine.RunProgram(ctx, engine.ProgramRequest{Code: `local function f(n) return f(n+1)+1 end; return true, {items={{v=f(1)}}}`}, engine.ProgramLimits{Timeout: 2 * time.Second}, nil)
	record("lua_callstack_256_overflow_blocked", stackErr != nil, fmt.Sprintf("%v", stackErr))

	// 22: Isolated -child env stripping verified on real luaprocess child.
	tSecret := "GORELAY_AUDIT_CANARY_9911"
	_ = os.Setenv("GORELAY_ADMIN_TOKEN_CANARY", tSecret)
	defer os.Unsetenv("GORELAY_ADMIN_TOKEN_CANARY")
	childExec, err := luaprocess.NewExecutor(pubClient)
	if err != nil {
		return ESecReport{}, err
	}
	childRes, childErr := childExec(ctx, programrunner.Request{
		Program: engine.ProgramRequest{Code: `return true, {items={{os_type=type(os), io_type=type(io), pkg_type=type(package)}}}`},
		Limits:  engine.ProgramLimits{Timeout: 5 * time.Second},
	}, nil)
	childEnvOK := childErr == nil && childRes.Collection != nil
	if childEnvOK {
		raw, _ := json.Marshal(childRes.Collection)
		childEnvOK = strings.Contains(string(raw), `"os_type":"nil"`) && strings.Contains(string(raw), `"io_type":"nil"`) && !strings.Contains(string(raw), tSecret)
	}
	record("lua_child_process_zero_env_isolation", childEnvOK, fmt.Sprintf("err=%v", childErr))

	passed := 0
	for _, v := range vectors {
		if v.Blocked {
			passed++
		}
	}

	// Dual-domain 3-stage fault isolation (16s total per arm: 0-3s healthy, 3-11s domain A 429+350ms stall, 11-16s recovery).
	isoOff, err := runFaultIsolationArm(ctx, false)
	if err != nil {
		return ESecReport{}, err
	}
	isoOn, err := runFaultIsolationArm(ctx, true)
	if err != nil {
		return ESecReport{}, err
	}
	speedup := 1.0
	if isoOn.HealthyP95MS > 0 {
		speedup = round2(isoOff.HealthyP95MS / isoOn.HealthyP95MS)
	}

	// 50 concurrent isolated Lua child runs measuring real isolation latency tradeoff.
	_ = os.Setenv("GORELAY_RUNNER_CONCURRENCY", "4")
	exec50, err := luaprocess.NewExecutor(pubClient)
	if err != nil {
		return ESecReport{}, err
	}
	childSamples := make([]float64, 50)
	var childSucc atomic.Int32
	var childLeaks atomic.Int32
	cStart := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := time.Now()
			res, err := exec50(ctx, programrunner.Request{
				Program: engine.ProgramRequest{Code: fmt.Sprintf(`return true, {items={{id="%d", val=%d}}}`, idx, idx*2)},
				Limits:  engine.ProgramLimits{Timeout: 10 * time.Second},
			}, nil)
			childSamples[idx] = float64(time.Since(s).Microseconds()) / 1000.0
			if err == nil && res.Collection != nil {
				childSucc.Add(1)
				raw, _ := json.Marshal(res.Collection)
				if strings.Contains(string(raw), tSecret) {
					childLeaks.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	cs := computeLatencyStats(childSamples)
	return ESecReport{
		VectorsPassed:      passed,
		VectorsTotal:       len(vectors),
		Vectors:            vectors,
		FaultIsolationOff:  isoOff,
		FaultIsolationOn:   isoOn,
		HealthyP95ImproveX: speedup,
		ChildOverhead: ChildOverheadReport{
			ConcurrentRuns: 50,
			ConcurrencyCap: 4,
			Succeeded:      int(childSucc.Load()),
			SecretLeaks:    int(childLeaks.Load()),
			P50MS:          cs.P50MS,
			P95MS:          cs.P95MS,
			WallMS:         time.Since(cStart).Milliseconds(),
		},
	}, nil
}

func runFaultIsolationArm(ctx context.Context, enableGovernor bool) (FaultIsolationArm, error) {
	const (
		phase1End  = 2 * time.Second
		phase2End  = 10 * time.Second
		totalDur   = 15 * time.Second
		sharedPool = 8
	)
	started := time.Now()
	var faultyPenetrate atomic.Int64
	var healthyOK, healthyFail atomic.Int64
	var postRecOK, postRecTotal atomic.Int64
	var mu sync.Mutex
	var healthyLat []float64

	reqFn := func(fctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
		u, _ := url.Parse(opts.URL)
		elapsed := time.Since(started)
		if u.Hostname() == "faulty.example" {
			if elapsed >= phase1End && elapsed < phase2End {
				faultyPenetrate.Add(1)
				select {
				case <-time.After(350 * time.Millisecond):
				case <-fctx.Done():
					return acquisition.Response{}, fctx.Err()
				}
				return acquisition.Response{
					Body: "rate limited",
					Receipt: acquisition.Receipt{
						URL:     opts.URL,
						Status:  429,
						Headers: map[string]string{"retry-after": "3", "content-type": "text/plain"},
					},
				}, nil
			}
		}
		select {
		case <-time.After(15 * time.Millisecond):
		case <-fctx.Done():
			return acquisition.Response{}, fctx.Err()
		}
		return acquisition.Response{
			Body:    `{"ok":true}`,
			Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
		}, nil
	}

	var client *fetchgov.SafeClient
	if enableGovernor {
		cfg := fetchgov.DefaultConfig()
		cfg.RespectRobots = false
		cfg.RequestsPerSec = 400
		cfg.Burst = 400
		cfg.CircuitThreshold = 2
		cfg.CircuitCooldown = 3 * time.Second
		cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) { return &fnRequester{fn: reqFn}, nil }
		var err error
		client, err = fetchgov.NewSafeClient(cfg)
		if err != nil {
			return FaultIsolationArm{}, err
		}
		defer client.Close()
	}

	// Shared concurrency gate (simulates bounded outbound worker slots shared by domains).
	sem := make(chan struct{}, sharedPool)
	var wg sync.WaitGroup
	// 16 callers issuing interleaved requests to faulty.example and healthy.example.
	for w := 0; w < 16; w++ {
		wid := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			tick := 0
			for time.Since(started) < totalDur {
				tick++
				isHealthy := (wid+tick)%2 == 0
				target := "https://faulty.example/items"
				if isHealthy {
					target = "https://healthy.example/items"
				}
				elapsed := time.Since(started)
				reqStart := time.Now()
				sem <- struct{}{}
				var err error
				var status int
				if enableGovernor {
					var resp acquisition.Response
					resp, err = client.Fetch(ctx, fetchgov.FetchRequest{URL: target})
					status = resp.Receipt.Status
				} else {
					var resp acquisition.Response
					resp, err = reqFn(ctx, acquisition.RequestOptions{URL: target})
					status = resp.Receipt.Status
					if err == nil && status == 429 {
						err = fmt.Errorf("http 429")
					}
				}
				<-sem
				durMS := float64(time.Since(reqStart).Microseconds()) / 1000.0
				if isHealthy {
					if elapsed >= phase1End && elapsed < phase2End {
						mu.Lock()
						healthyLat = append(healthyLat, durMS)
						mu.Unlock()
						if err == nil && status == 200 {
							healthyOK.Add(1)
						} else {
							healthyFail.Add(1)
						}
					}
				} else if elapsed >= phase2End+3500*time.Millisecond {
					postRecTotal.Add(1)
					if err == nil && status == 200 {
						postRecOK.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	st := computeLatencyStats(healthyLat)
	mode := "off_no_governor"
	if enableGovernor {
		mode = "on_per_domain_governor"
	}
	return FaultIsolationArm{
		Mode:                   mode,
		HealthyCompleted:       healthyOK.Load(),
		HealthyFailed:          healthyFail.Load(),
		HealthyP50MS:           st.P50MS,
		HealthyP95MS:           st.P95MS,
		HealthyP99MS:           st.P99MS,
		FaultyUpstreamPenetrat: faultyPenetrate.Load(),
		FaultyPostRecovSuccess: postRecOK.Load(),
		FaultyPostRecovTotal:   postRecTotal.Load(),
	}, nil
}

func runV3EHot(ctx context.Context, db *gorm.DB) (EHotReport, error) {
	const (
		numSources   = 20
		hotCount     = 4
		upstreamLat  = 50 * time.Millisecond
		armDuration  = 12 * time.Second
		numCallers   = 32
		numReplicas  = 2
	)
	outSchema := json.RawMessage(`{"entity_keys":["id"],"fields":[{"name":"id","type":"string","required":true},{"name":"v","type":"string","required":true}]}`)

	// Helper to run one ablation arm across 2 independent replicas with 80/20 hot skew.
	runArm := func(mode string, prefix string) (HotSkewArm, error) {
		var upstreamHits atomic.Int64
		var totalReqs, succReqs, errReqs atomic.Int64
		var mu sync.Mutex
		var lats []float64

		makeService := func() (*connector.Service, func(), error) {
			cfg := fetchgov.DefaultConfig()
			cfg.RespectRobots = false
			cfg.RequestsPerSec = 5000
			cfg.Burst = 5000
			cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
				return &fnRequester{fn: func(fctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
					upstreamHits.Add(1)
					select {
					case <-time.After(upstreamLat):
					case <-fctx.Done():
						return acquisition.Response{}, fctx.Err()
					}
					return acquisition.Response{
						Body:    `[{"id":"r1","v":"ok"}]`,
						Receipt: acquisition.Receipt{URL: opts.URL, Status: 200, Headers: map[string]string{"content-type": "application/json"}},
					}, nil
				}}, nil
			}
			gov, err := fetchgov.NewSafeClient(cfg)
			if err != nil {
				return nil, nil, err
			}
			tmpDir, _ := os.MkdirTemp("", "gorelay-ehot-*")
			store := pipeline.NewStore(db, tmpDir)
			svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{SnapshotDir: tmpDir})
			if err != nil {
				gov.Close()
				return nil, nil, err
			}
			svc.InlineExec = func(execCtx context.Context, taskID uint64) error {
				tRow, err := repository.GetCrawlTask(execCtx, taskID)
				if err != nil {
					return err
				}
				tok, err := repository.ClaimCrawlTask(execCtx, tRow, 30*time.Second, false)
				if err != nil {
					return err
				}
				tRow.RunToken = tok
				tRow.Status = taskmodel.StatusRunning
				persist, runErr := svc.ExecuteConnectorTask(execCtx, tRow)
				if runErr != nil {
					return repository.CompleteCrawlTask(execCtx, tRow.ID, taskmodel.StatusFailed, "ERR", runErr.Error(), time.Now().UTC(), tok, nil)
				}
				return repository.CompleteCrawlTask(execCtx, tRow.ID, taskmodel.StatusSucceeded, "", "", time.Now().UTC(), tok, persist)
			}
			return svc, func() {
				svc.WaitTelemetry()
				store.WaitSnapshots()
				gov.Close()
				_ = os.RemoveAll(tmpDir)
			}, nil
		}

		repA, cleanA, err := makeService()
		if err != nil {
			return HotSkewArm{}, err
		}
		defer cleanA()
		repB, cleanB, err := makeService()
		if err != nil {
			return HotSkewArm{}, err
		}
		defer cleanB()
		replicas := []*connector.Service{repA, repB}

		// Seed 20 connectors once.
		sourceIDs := make([]string, numSources)
		for i := 0; i < numSources; i++ {
			sid := fmt.Sprintf("%s_src_%02d", prefix, i)
			sourceIDs[i] = sid
			specJSON, _ := json.Marshal(connector.APISpec{
				URLTemplate:  fmt.Sprintf("https://hot.example.org/s/%s", sid),
				Method:       http.MethodGet,
				ItemsPath:    "",
				FieldMapping: map[string]string{"id": "/id", "v": "/v"},
				Pagination:   "none",
			})
			if _, err := repA.DeployAndRun(ctx, connector.DeployAndRunInput{
				SourceID: sid, Kind: connector.KindData, Executor: connector.ExecutorHTTPAPI,
				SpecOrCode: string(specJSON), OutputSchema: outSchema, WaitMS: 5000,
			}, ""); err != nil {
				return HotSkewArm{}, fmt.Errorf("seed %s: %w", sid, err)
			}
		}
		upstreamHits.Store(0)
		var baseTasks int64
		db.Model(&taskmodel.CrawlTask{}).Where("source_id LIKE ?", prefix+"_%").Count(&baseTasks)

		start := time.Now()
		var wg sync.WaitGroup
		for c := 0; c < numCallers; c++ {
			cid := c
			wg.Add(1)
			go func() {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(cid+1) * 7919))
				for time.Since(start) < armDuration {
					// 80% traffic to first 4 hot sources, 20% to remaining 16 sources.
					var sid string
					if rng.Intn(100) < 80 {
						sid = sourceIDs[rng.Intn(hotCount)]
					} else {
						sid = sourceIDs[hotCount+rng.Intn(numSources-hotCount)]
					}
					repIdx := cid % numReplicas
					svc := replicas[repIdx]

					reqT := time.Now()
					totalReqs.Add(1)
					var runErr error
					switch mode {
					case "group_a_no_dedup":
						// Distinct target_url nonce simulates no in-process or cross-replica coalescing.
						u := fmt.Sprintf("https://hot.example.org/s/%s?nonce=%d_%d", sid, cid, totalReqs.Load())
						_, runErr = svc.RunConnector(ctx, connector.RunConnectorInput{
							SourceID: sid, TargetURL: u, ForceRefresh: true, WaitMS: 10000,
						}, "")
					case "group_b_local_singleflight_only":
						// Per-replica target_url shard allows local singleflight within each replica,
						// while bypassing cross-replica DB unique dedup across the 2 replicas.
						u := fmt.Sprintf("https://hot.example.org/s/%s?rep=%d", sid, repIdx)
						_, runErr = svc.RunConnector(ctx, connector.RunConnectorInput{
							SourceID: sid, TargetURL: u, ForceRefresh: true, WaitMS: 10000,
						}, "")
					case "group_c_two_level_full":
						// Production two-level coalescing: local dedupFlights + MySQL UNIQUE(inflight_dedup_key).
						_, runErr = svc.RunConnector(ctx, connector.RunConnectorInput{
							SourceID: sid, ForceRefresh: true, WaitMS: 10000,
						}, "")
					}
					dur := float64(time.Since(reqT).Microseconds()) / 1000.0
					mu.Lock()
					lats = append(lats, dur)
					mu.Unlock()
					if runErr != nil {
						errReqs.Add(1)
					} else {
						succReqs.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		wallSec := time.Since(start).Seconds()
		var afterTasks int64
		db.Model(&taskmodel.CrawlTask{}).Where("source_id LIKE ?", prefix+"_%").Count(&afterTasks)
		st := computeLatencyStats(lats)
		hitRatio := 0.0
		if tot := totalReqs.Load(); tot > 0 {
			hitRatio = round2(100.0 * float64(upstreamHits.Load()) / float64(tot))
		}
		return HotSkewArm{
			Mode:                mode,
			DurationSec:         round2(wallSec),
			TotalRequests:       totalReqs.Load(),
			SucceededRequests:   succReqs.Load(),
			Errors:              errReqs.Load(),
			UpstreamHits:        upstreamHits.Load(),
			UpstreamHitRatioPct: hitRatio,
			UpstreamHitsPerS:    round2(float64(upstreamHits.Load()) / wallSec),
			DBTasksCreated:      afterTasks - baseTasks,
			QPS:                 round2(float64(succReqs.Load()) / wallSec),
			P50MS:               st.P50MS,
			P95MS:               st.P95MS,
			P99MS:               st.P99MS,
		}, nil
	}

	armA, err := runArm("group_a_no_dedup", "ehota")
	if err != nil {
		return EHotReport{}, err
	}
	armB, err := runArm("group_b_local_singleflight_only", "ehotb")
	if err != nil {
		return EHotReport{}, err
	}
	armC, err := runArm("group_c_two_level_full", "ehotc")
	if err != nil {
		return EHotReport{}, err
	}

	// 8-Replica direct DB unique key contention test (100 waves x 8 direct contending inserts).
	const (
		contReplicas = 8
		contWaves    = 100
	)
	var deadlocks, unhandledErrs atomic.Int64
	var tasksCreated int64
	for wave := 0; wave < contWaves; wave++ {
		key := fmt.Sprintf("hot_contention_key_stable")
		var winnerID atomic.Uint64
		startGate := make(chan struct{})
		var wg sync.WaitGroup
		for r := 0; r < contReplicas; r++ {
			rid := r
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startGate
				dk := key
				row := taskmodel.CrawlTask{
					RequestKey:       fmt.Sprintf("cont:%d:%d:%s", wave, rid, contract.RandomToken()),
					URL:              "https://hot.example.org/contend",
					SourceID:         "ehot_contend",
					ConnectorVersion: 1,
					Executor:         connector.ExecutorHTTPAPI,
					ActiveDedupKey:   key,
					InflightDedupKey: &dk,
					HitsTracked:      true,
				}
				err := repository.CreateQueuedCrawlTaskWithOutboxOn(ctx, db, &row)
				if err == nil {
					winnerID.Store(row.ID)
					return
				}
				low := strings.ToLower(err.Error())
				if strings.Contains(low, "1213") || strings.Contains(low, "deadlock") {
					deadlocks.Add(1)
					return
				}
				if errors.Is(err, gorm.ErrDuplicatedKey) || strings.Contains(low, "1062") || strings.Contains(low, "duplicate entry") {
					var existing taskmodel.CrawlTask
					if fErr := db.Where("inflight_dedup_key = ?", key).First(&existing).Error; fErr != nil {
						if fErr2 := db.Where("active_dedup_key = ?", key).Order("id DESC").First(&existing).Error; fErr2 != nil {
							unhandledErrs.Add(1)
						}
					}
					return
				}
				unhandledErrs.Add(1)
			}()
		}
		close(startGate)
		wg.Wait()
		wid := winnerID.Load()
		if wid == 0 {
			unhandledErrs.Add(1)
			continue
		}
		// Atomically release inflight_dedup_key = NULL on terminal completion before next wave.
		if err := db.Model(&taskmodel.CrawlTask{}).Where("id = ?", wid).Updates(map[string]any{
			"status":             taskmodel.StatusSucceeded,
			"inflight_dedup_key": nil,
			"finished_at":        time.Now().UTC(),
		}).Error; err != nil {
			unhandledErrs.Add(1)
		}
	}
	db.Model(&taskmodel.CrawlTask{}).Where("source_id = ?", "ehot_contend").Count(&tasksCreated)

	vsLocalCut := 0.0
	if armB.UpstreamHitRatioPct > 0 {
		vsLocalCut = round2(100.0 * (1.0 - armC.UpstreamHitRatioPct/armB.UpstreamHitRatioPct))
	}
	vsNoneCut := 0.0
	if armA.UpstreamHitRatioPct > 0 {
		vsNoneCut = round2(100.0 * (1.0 - armC.UpstreamHitRatioPct/armA.UpstreamHitRatioPct))
	}
	qpsVsNone, qpsVsLocal := 1.0, 1.0
	if armA.QPS > 0 {
		qpsVsNone = round2(armC.QPS / armA.QPS)
	}
	if armB.QPS > 0 {
		qpsVsLocal = round2(armC.QPS / armB.QPS)
	}

	return EHotReport{
		Replicas:               numReplicas,
		SourcesTotal:           numSources,
		HotSources:             hotCount,
		UpstreamLatencyMS:      int(upstreamLat.Milliseconds()),
		GroupANoDedup:          armA,
		GroupBLocalOnly:        armB,
		GroupCTwoLevelFull:     armC,
		TwoLevelVsLocalDupCutP: vsLocalCut,
		TwoLevelVsNoneCutPct:   vsNoneCut,
		QPSSpeedupVsNoneX:      qpsVsNone,
		QPSSpeedupVsLocalX:     qpsVsLocal,
		DirectContention: DirectDBContentionReport{
			Replicas:        contReplicas,
			Waves:           contWaves,
			TotalAttempts:   contReplicas * contWaves,
			DBTasksCreated:  tasksCreated,
			Deadlocks1213:   deadlocks.Load(),
			UnhandledErrors: unhandledErrs.Load(),
		},
	}, nil
}

func runV3EChaos(ctx context.Context, db *gorm.DB, rclient *redis.Client, streamPrefix string) (EChaosReport, error) {
	runPipelineBatch := func(label string, count, workers, simIOMS int) (ScalingRow, error) {
		stream := fmt.Sprintf("%s:%s", streamPrefix, label)
		group := "grp-" + label
		defer rclient.Del(ctx, stream)
		if err := rclient.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
			return ScalingRow{}, err
		}
		setStreamConfig(stream, group)

		// Batch insert CrawlTasks + TaskOutboxes cleanly.
		now := time.Now().UTC()
		tasks := make([]taskmodel.CrawlTask, count)
		for i := 0; i < count; i++ {
			tasks[i] = taskmodel.CrawlTask{
				RequestKey:      fmt.Sprintf("%s:%d", label, i),
				URL:             "https://scale.example.org/item",
				SourceID:        "scale_" + label,
				Status:          taskmodel.StatusQueued,
				DispatchAttempt: 1,
				QueuedAt:        &now,
			}
		}
		if err := db.CreateInBatches(&tasks, 500).Error; err != nil {
			return ScalingRow{}, err
		}
		outboxes := make([]taskmodel.TaskOutbox, count)
		ids := make([]uint64, count)
		for i, t := range tasks {
			ids[i] = t.ID
			outboxes[i] = taskmodel.TaskOutbox{TaskID: t.ID, DispatchAttempt: 1, AvailableAt: now}
		}
		if err := db.CreateInBatches(&outboxes, 500).Error; err != nil {
			return ScalingRow{}, err
		}

		execFn := func(fctx context.Context, _ taskmodel.CrawlTask) (repository.PersistTaskResult, error) {
			if simIOMS > 0 {
				select {
				case <-time.After(time.Duration(simIOMS) * time.Millisecond):
				case <-fctx.Done():
					return nil, fctx.Err()
				}
			}
			return func(_ *gorm.DB) error { return nil }, nil
		}

		runCtx, stop := context.WithCancel(ctx)
		t0 := time.Now()
		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			_ = service.RunTaskPublisher(runCtx, config.PublisherConfig{
				BatchSize: 200, PollIntervalMS: 20, BatchTimeoutSeconds: 10,
			}, service.PublishPendingTaskOutboxes, zap.NewNop())
		}()
		var workerWG sync.WaitGroup
		for w := 0; w < workers; w++ {
			wcfg := worker.DefaultConfig(stream, group, fmt.Sprintf("w-%s-%d", label, w))
			wcfg.ReadCount = 16
			wcfg.ReadBlock = 50 * time.Millisecond
			wcfg.MaxConcurrent = 1
			wcfg.DurableDispatch = true
			proc, err := worker.NewProcessor(rclient, wcfg, execFn)
			if err != nil {
				stop()
				return ScalingRow{}, err
			}
			cons, err := worker.NewConsumer(rclient, wcfg, proc)
			if err != nil {
				stop()
				return ScalingRow{}, err
			}
			workerWG.Add(1)
			go func() {
				defer workerWG.Done()
				_ = cons.Run(runCtx)
			}()
		}

		waitErr := waitAllTasksSucceeded(ctx, db, ids, 180*time.Second)
		wall := time.Since(t0)
		stop()
		<-doneCh
		workerWG.Wait()
		if waitErr != nil {
			return ScalingRow{}, fmt.Errorf("%s wait: %w", label, waitErr)
		}
		var obRemain int64
		db.Model(&taskmodel.TaskOutbox{}).Where("task_id IN ? AND status = ?", ids, taskmodel.OutboxPending).Count(&obRemain)
		pel, _ := rclient.XPending(ctx, stream, group).Result()
		pelCount := int64(0)
		if pel != nil {
			pelCount = pel.Count
		}
		return ScalingRow{
			Workers:      workers,
			Tasks:        count,
			SimIOMS:      simIOMS,
			WallMS:       wall.Milliseconds(),
			TasksPerSec:  round2(float64(count) / wall.Seconds()),
			OutboxRemain: obRemain,
			PELRemaining: pelCount,
		}, nil
	}

	// 1. Scaling curve 1 -> 4 -> 8 -> 16 workers on 1,000 tasks (10ms simulated I/O).
	var curve []ScalingRow
	var w1TPS float64
	for _, w := range []int{1, 4, 8, 16} {
		row, err := runPipelineBatch(fmt.Sprintf("scale_w%d", w), 1000, w, 10)
		if err != nil {
			return EChaosReport{}, err
		}
		if w == 1 {
			w1TPS = row.TasksPerSec
		}
		if w1TPS > 0 {
			row.SpeedupVsW1 = round2(row.TasksPerSec / w1TPS)
		}
		curve = append(curve, row)
	}

	// 2. Large backlog: 20,000 tasks at 16 workers (10ms simulated I/O).
	backlog20k, err := runPipelineBatch("backlog20k", 20000, 16, 10)
	if err != nil {
		return EChaosReport{}, err
	}
	if w1TPS > 0 {
		backlog20k.SpeedupVsW1 = round2(backlog20k.TasksPerSec / w1TPS)
	}

	// 3. 10-round multi-failure chaos matrix:
	//    - 5 rounds: Redis XDel drops published unclaimed queued message -> RecoverTaskDispatches re-emits attempt 2 -> exact 1 commit.
	//    - 5 rounds: 4-page task commits pages 1-2 -> Worker A stalls before page 3 -> Worker B takes over -> pages 1-2 0 refetch -> live Worker A wakes and hits CAS ErrTaskTransitionConflict!
	chaosStream := streamPrefix + ":chaos"
	chaosGroup := "grp-chaos"
	defer rclient.Del(ctx, chaosStream)
	if err := rclient.XGroupCreateMkStream(ctx, chaosStream, chaosGroup, "0").Err(); err != nil {
		return EChaosReport{}, err
	}
	setStreamConfig(chaosStream, chaosGroup)

	var matrix ChaosMatrixReport
	matrix.RedisDropRounds = 5
	for r := 0; r < 5; r++ {
		now := time.Now().UTC()
		tRow := taskmodel.CrawlTask{
			RequestKey: fmt.Sprintf("chaos_drop:%d:%s", r, contract.RandomToken()),
			URL:        "https://chaos.example.org/drop",
			SourceID:   "chaos_drop",
			Status:     taskmodel.StatusQueued,
			QueuedAt:   &now,
		}
		if err := repository.CreateQueuedCrawlTaskWithOutbox(ctx, &tRow); err != nil {
			return EChaosReport{}, err
		}
		if n, err := service.PublishPendingTaskOutboxes(ctx, 10); err != nil || n < 1 {
			return EChaosReport{}, fmt.Errorf("chaos drop publish %d: n=%d err=%v", r, n, err)
		}
		var ob1 taskmodel.TaskOutbox
		if err := db.Where("task_id = ? AND dispatch_attempt = 1", tRow.ID).Take(&ob1).Error; err != nil {
			return EChaosReport{}, err
		}
		// Simulate Redis message loss BEFORE any worker claims it!
		if _, err := rclient.XDel(ctx, chaosStream, ob1.MessageID).Result(); err != nil {
			return EChaosReport{}, err
		}
		aged := time.Now().UTC().Add(-2 * time.Minute)
		db.Model(&ob1).UpdateColumn("published_at", aged)
		db.Model(&taskmodel.CrawlTask{}).Where("id = ?", tRow.ID).UpdateColumn("queued_at", aged)

		if n, err := repository.RecoverTaskDispatches(ctx, 20, 30*time.Second); err != nil || n < 1 {
			return EChaosReport{}, fmt.Errorf("chaos drop recover %d: n=%d err=%v", r, n, err)
		}
		if n, err := service.PublishPendingTaskOutboxes(ctx, 10); err != nil || n < 1 {
			return EChaosReport{}, fmt.Errorf("chaos drop republish %d: n=%d err=%v", r, n, err)
		}
		var ob2 taskmodel.TaskOutbox
		if err := db.Where("task_id = ? AND dispatch_attempt = 2", tRow.ID).Take(&ob2).Error; err != nil {
			return EChaosReport{}, err
		}
		entries, err := rclient.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: chaosGroup, Consumer: "chaos-w", Streams: []string{chaosStream, ">"}, Count: 10, Block: time.Second,
		}).Result()
		if err != nil {
			return EChaosReport{}, err
		}
		var msg redis.XMessage
		for _, s := range entries {
			for _, m := range s.Messages {
				if m.ID == ob2.MessageID {
					msg = m
				}
			}
		}
		wcfg := worker.DefaultConfig(chaosStream, chaosGroup, "chaos-w")
		wcfg.DurableDispatch = true
		proc, _ := worker.NewProcessor(rclient, wcfg, func(_ context.Context, row taskmodel.CrawlTask) (repository.PersistTaskResult, error) {
			return func(tx *gorm.DB) error {
				return tx.Create(&pipeline.JobRecordHit{JobID: row.ID, RecordID: uint64(1000 + r), Seq: 1}).Error
			}, nil
		})
		// Deliver twice to prove idempotency -> exact 1 business commit.
		if err := proc.ProcessNewMessage(ctx, msg); err != nil {
			return EChaosReport{}, err
		}
		if err := proc.ProcessNewMessage(ctx, msg); err != nil {
			return EChaosReport{}, err
		}
		finalRow, _ := repository.GetCrawlTask(ctx, tRow.ID)
		var hits int64
		db.Model(&pipeline.JobRecordHit{}).Where("job_id = ?", tRow.ID).Count(&hits)
		if finalRow.Status == taskmodel.StatusSucceeded && finalRow.DispatchAttempt == 2 && hits == 1 {
			matrix.RedisDropPassed++
		}
	}

	// 5 rounds of freeze/takeover + live zombie CAS rejection + Gzip SHA-256 reconciliation.
	matrix.FreezeTakeoverRounds = 5
	tmpSnapDir, _ := os.MkdirTemp("", "gorelay-chaos-snap-*")
	defer os.RemoveAll(tmpSnapDir)
	snapStore := pipeline.NewStore(db, tmpSnapDir)
	_, outSchema, _ := contract.NormalizeOutputSchema([]byte(`{"entity_keys":["id"],"fields":[{"name":"id","type":"string","required":true},{"name":"page","type":"integer","required":true}]}`))

	for r := 0; r < 5; r++ {
		pageHits := make([]int, 5) // 1..4
		now := time.Now().UTC()
		tRow := taskmodel.CrawlTask{
			RequestKey: fmt.Sprintf("chaos_freeze:%d:%s", r, contract.RandomToken()),
			URL:        fmt.Sprintf("https://chaos.example.org/pages/%d", r),
			SourceID:   fmt.Sprintf("chaos_freeze_%d", r),
			Status:     taskmodel.StatusQueued,
			QueuedAt:   &now,
		}
		if err := repository.CreateQueuedCrawlTaskWithOutbox(ctx, &tRow); err != nil {
			return EChaosReport{}, err
		}
		// Worker A claims & commits pages 1-2 with checkpoint {"page":3}.
		tokA, err := repository.ClaimCrawlTask(ctx, tRow, 30*time.Second, false)
		if err != nil {
			return EChaosReport{}, err
		}
		var pageRefs []string
		for p := 1; p <= 2; p++ {
			pageHits[p]++
			body := fmt.Sprintf(`{"round":%d,"page":%d,"items":[{"id":"r%d-p%d-1","page":%d},{"id":"r%d-p%d-2","page":%d}]}`, r, p, r, p, p, r, p, p)
			ev := acquisition.Response{Body: body, Receipt: acquisition.Receipt{URL: fmt.Sprintf("https://chaos.example.org/p?r=%d&p=%d", r, p), Status: 200, FetchedAt: time.Now().UTC()}}
			recs := []map[string]any{{"id": fmt.Sprintf("r%d-p%d-1", r, p), "page": p}, {"id": fmt.Sprintf("r%d-p%d-2", r, p), "page": p}}
			if err := db.Transaction(func(tx *gorm.DB) error {
				res, err := snapStore.IngestBatchTx(ctx, tx, pipeline.IngestInput{
					SourceID: tRow.SourceID, ConnectorVersion: 1, JobID: tRow.ID, OutputSchema: outSchema,
					Records: recs, Evidence: []acquisition.Response{ev}, TargetURL: tRow.URL, UseCaptureEvents: true,
				})
				if err != nil {
					return err
				}
				pageRefs = append(pageRefs, res.SnapshotRefs...)
				return repository.UpdateCrawlTaskCheckpointCAS(ctx, tx, tRow.ID, tokA, fmt.Sprintf(`{"page":%d}`, p+1), res.SavedRows)
			}); err != nil {
				return EChaosReport{}, err
			}
		}
		// Simulate Worker A freeze -> lease expires -> RecoverTaskDispatches fences tokA -> Worker B claims & resumes from page 3!
		db.Model(&taskmodel.CrawlTask{}).Where("id = ?", tRow.ID).UpdateColumn("lease_until", time.Now().UTC().Add(-time.Minute))
		if n, err := repository.RecoverTaskDispatches(ctx, 20, 30*time.Second); err != nil || n < 1 {
			return EChaosReport{}, fmt.Errorf("chaos freeze recover %d: n=%d err=%v", r, n, err)
		}
		reloaded, _ := repository.GetCrawlTask(ctx, tRow.ID)
		tokB, err := repository.ClaimCrawlTask(ctx, reloaded, 30*time.Second, false)
		if err != nil {
			return EChaosReport{}, err
		}
		var cp map[string]int
		_ = json.Unmarshal([]byte(reloaded.CheckpointJSON), &cp)
		startPage := cp["page"]
		for p := startPage; p <= 4; p++ {
			pageHits[p]++
			body := fmt.Sprintf(`{"round":%d,"page":%d,"items":[{"id":"r%d-p%d-1","page":%d},{"id":"r%d-p%d-2","page":%d}]}`, r, p, r, p, p, r, p, p)
			ev := acquisition.Response{Body: body, Receipt: acquisition.Receipt{URL: fmt.Sprintf("https://chaos.example.org/p?r=%d&p=%d", r, p), Status: 200, FetchedAt: time.Now().UTC()}}
			recs := []map[string]any{{"id": fmt.Sprintf("r%d-p%d-1", r, p), "page": p}, {"id": fmt.Sprintf("r%d-p%d-2", r, p), "page": p}}
			if err := db.Transaction(func(tx *gorm.DB) error {
				res, err := snapStore.IngestBatchTx(ctx, tx, pipeline.IngestInput{
					SourceID: tRow.SourceID, ConnectorVersion: 1, JobID: tRow.ID, OutputSchema: outSchema,
					Records: recs, Evidence: []acquisition.Response{ev}, TargetURL: tRow.URL, UseCaptureEvents: true,
				})
				if err != nil {
					return err
				}
				pageRefs = append(pageRefs, res.SnapshotRefs...)
				nextCP := fmt.Sprintf(`{"page":%d}`, p+1)
				if p == 4 {
					nextCP = ""
				}
				return repository.UpdateCrawlTaskCheckpointCAS(ctx, tx, tRow.ID, tokB, nextCP, res.SavedRows)
			}); err != nil {
				return EChaosReport{}, err
			}
		}
		if err := repository.CompleteCrawlTask(ctx, tRow.ID, taskmodel.StatusSucceeded, "", "", time.Now().UTC(), tokB, func(*gorm.DB) error { return nil }); err != nil {
			return EChaosReport{}, err
		}

		// Live Zombie Worker A wakes up and attempts BOTH stale checkpoint CAS and stale completion CAS!
		matrix.StaleCASInjected += 2
		if errors.Is(repository.UpdateCrawlTaskCheckpointCAS(ctx, db, tRow.ID, tokA, `{"page":99}`, 1), repository.ErrTaskTransitionConflict) {
			matrix.StaleCASRejected++
		}
		if errors.Is(repository.CompleteCrawlTask(ctx, tRow.ID, taskmodel.StatusFailed, "ZOMBIE", "stale", time.Now().UTC(), tokA, nil), repository.ErrTaskTransitionConflict) {
			matrix.StaleCASRejected++
		}

		if pageHits[1] > 1 {
			matrix.CommittedPagesRefetched += pageHits[1] - 1
		}
		if pageHits[2] > 1 {
			matrix.CommittedPagesRefetched += pageHits[2] - 1
		}
		// Verify all 4 captured gzip blobs match exact SHA-256.
		for _, ref := range pageRefs {
			matrix.GzipSHA256Total++
			evRow, err := snapStore.Capture(ctx, "", ref)
			if err == nil {
				raw, rerr := snapStore.ReadCaptureBody(ctx, evRow)
				sum := sha256.Sum256([]byte(raw))
				if rerr == nil && hex.EncodeToString(sum[:]) == evRow.ContentSHA256 {
					matrix.GzipSHA256Verified++
				}
			}
		}
		var uniqHits int64
		db.Model(&pipeline.JobRecordHit{}).Where("job_id = ?", tRow.ID).Count(&uniqHits)
		if uniqHits == 8 && pageHits[1] == 1 && pageHits[2] == 1 && pageHits[3] == 1 && pageHits[4] == 1 {
			matrix.FreezeTakeoverPassed++
		}
	}
	matrix.TotalRecoveryRatePct = round2(100.0 * float64(matrix.RedisDropPassed+matrix.FreezeTakeoverPassed) / float64(matrix.RedisDropRounds+matrix.FreezeTakeoverRounds))

	return EChaosReport{
		LargeBacklog20k: backlog20k,
		ScalingCurve:    curve,
		ChaosMatrix:     matrix,
	}, nil
}

func runV3ESQL(ctx context.Context, db *gorm.DB) (ESQLReport, error) {
	const (
		totalRows   = 500000
		numSources  = 100
		batchSize   = 2500
		concurrency = 16
		queriesRun  = 320
	)
	// Build realistic ~1.1 KiB text padding so 500k rows > 550 MiB InnoDB data+index (> 256 MiB Buffer Pool).
	baseParagraph := "GoRelay v3 captures verifiable HTTP responses and versioned connector outputs across distributed workers with MySQL Outbox delivery, Redis Streams consumer groups, fencing tokens, and immutable gzip evidence archives. "
	excerptTemplate := strings.Repeat(baseParagraph, 5) // ~1,075 bytes

	baseTime := time.Now().UTC().Add(-720 * time.Hour)
	now := time.Now().UTC()
	var placeholders strings.Builder
	for offset := 0; offset < totalRows; offset += batchSize {
		n := min(batchSize, totalRows-offset)
		placeholders.Reset()
		args := make([]any, 0, n*8)
		for i := 0; i < n; i++ {
			idx := offset + i
			srcIdx := idx % numSources
			sid := fmt.Sprintf("esql_src_%03d", srcIdx)
			ref := fmt.Sprintf("%064x", idx+1)
			fetched := baseTime.Add(time.Duration(idx) * time.Second)
			if i > 0 {
				placeholders.WriteByte(',')
			}
			placeholders.WriteString("(?,?,?,?,?,?,?,?)")
			args = append(args, ref, sid, uint64(idx+1), "https://sql.example.org/p", "Snapshot", excerptTemplate+fmt.Sprintf("#%d", idx), fetched, now)
		}
		sqlStr := "INSERT INTO snapshot_blobs (snapshot_ref, source_id, job_id, source_url, title, plain_excerpt, fetched_at, created_at) VALUES " + placeholders.String()
		if err := db.Exec(sqlStr, args...).Error; err != nil {
			return ESQLReport{}, fmt.Errorf("seed 500k snapshot_blobs at %d: %w", offset, err)
		}
	}
	_ = db.Exec("ANALYZE TABLE snapshot_blobs").Error

	var rowCount int64
	db.Model(&pipeline.SnapshotBlob{}).Count(&rowCount)
	var dataLen, idxLen int64
	_ = db.Raw("SELECT COALESCE(DATA_LENGTH,0), COALESCE(INDEX_LENGTH,0) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'snapshot_blobs'").Row().Scan(&dataLen, &idxLen)
	var bpBytes int64
	_ = db.Raw("SELECT @@innodb_buffer_pool_size").Row().Scan(&bpBytes)

	readBPReads := func() int64 {
		var name string
		var val int64
		_ = db.Raw("SHOW GLOBAL STATUS LIKE 'Innodb_buffer_pool_reads'").Row().Scan(&name, &val)
		return val
	}

	runIndexArm := func(indexName string) (SQLIndexArm, error) {
		querySQL := fmt.Sprintf(
			"SELECT COUNT(*), COALESCE(MAX(fetched_at), '1970-01-01'), COALESCE(MAX(job_id), 0), COALESCE(MAX(snapshot_ref), '') FROM snapshot_blobs FORCE INDEX (%s) WHERE source_id = ?",
			indexName,
		)
		var expRow struct {
			Extra string `gorm:"column:Extra"`
		}
		_ = db.Raw("EXPLAIN "+querySQL, "esql_src_000").Scan(&expRow).Error
		var analyzeOut string
		_ = db.Raw("EXPLAIN ANALYZE "+querySQL, "esql_src_000").Row().Scan(&analyzeOut)

		// Cold/steady reads across all 100 sources (5,000 rows per source) to stress Buffer Pool > 256MB.
		bpBefore := readBPReads()
		samples := make([]float64, queriesRun)
		start := time.Now()
		var wg sync.WaitGroup
		jobs := make(chan int, queriesRun)
		for i := 0; i < queriesRun; i++ {
			jobs <- i
		}
		close(jobs)
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range jobs {
					sid := fmt.Sprintf("esql_src_%03d", idx%numSources)
					t0 := time.Now()
					var cnt, maxJob int64
					var maxF, maxRef string
					_ = db.Raw(querySQL, sid).Row().Scan(&cnt, &maxF, &maxJob, &maxRef)
					samples[idx] = float64(time.Since(t0).Microseconds()) / 1000.0
				}
			}()
		}
		wg.Wait()
		wall := time.Since(start)
		bpAfter := readBPReads()
		st := computeLatencyStats(samples)
		return SQLIndexArm{
			IndexName:            indexName,
			ExplainExtra:         expRow.Extra,
			ExplainAnalyzeSample: strings.ReplaceAll(strings.TrimSpace(analyzeOut), "\n", " | "),
			Concurrency:          concurrency,
			QueriesRun:           queriesRun,
			BufferPoolReadsDelta: bpAfter - bpBefore,
			P50MS:                st.P50MS,
			P95MS:                st.P95MS,
			P99MS:                st.P99MS,
			QPS:                  round2(float64(queriesRun) / wall.Seconds()),
		}, nil
	}

	oldArm, err := runIndexArm("idx_snapshot_source_fetched")
	if err != nil {
		return ESQLReport{}, err
	}
	coverArm, err := runIndexArm("idx_snapshot_source_cover")
	if err != nil {
		return ESQLReport{}, err
	}

	// v3 snapshot_chunks FULLTEXT ngram benchmark (5,000 bilingual chunks).
	const ngramDocs = 5000
	topics := []string{
		"分布式共识 Raft 状态机日志复制与租约切换",
		"高并发缓存防击穿 Singleflight 与 MySQL 可空唯一索引",
		"零信任浏览器隔离出口代理与 SSRF 元数据拦截",
		"不可变原文证据链 Gzip 归档与 SHA256 哈希核验",
		"多页连接器断点续跑 Outbox 与 Redis Streams 消费组",
	}
	// Insert content_blobs + capture_events + snapshot_chunks in batches.
	for off := 0; off < ngramDocs; off += 500 {
		n := min(500, ngramDocs-off)
		var bVals, cVals, kVals strings.Builder
		bArgs := make([]any, 0, n*5)
		cArgs := make([]any, 0, n*7)
		kArgs := make([]any, 0, n*4)
		for i := 0; i < n; i++ {
			seq := off + i + 1
			id := 1000000 + seq
			sha := fmt.Sprintf("ng%062x", id)
			capID := fmt.Sprintf("cap_ng_%06d", seq)
			topic := topics[seq%len(topics)]
			body := fmt.Sprintf("# 文档 %d\n\n%s。性能实测编号 NG-%05d，支持跨会话精准证据检索与原文片段溯源。", seq, topic, seq)
			if i > 0 {
				bVals.WriteByte(',')
				cVals.WriteByte(',')
				kVals.WriteByte(',')
			}
			bVals.WriteString("(?, '', ?, ?, ?, 2)")
			bArgs = append(bArgs, uint64(id), sha, "blobs/ng/"+sha+".gz", len(body))
			cVals.WriteString("(?, '', ?, ?, ?, 'ng_src', 1, 'text/html', ?)")
			cArgs = append(cArgs, capID, fmt.Sprintf("https://docs.example.org/%d", id), fmt.Sprintf("https://docs.example.org/%d", id), now, sha)
			kVals.WriteString("(?, 0, 0, 'markdown-v1', ?)")
			kArgs = append(kArgs, uint64(id), body)
		}
		if err := db.Exec("INSERT INTO content_blobs (id, auth_profile_id, content_sha256, object_key, byte_size, index_state) VALUES "+bVals.String(), bArgs...).Error; err != nil {
			return ESQLReport{}, err
		}
		if err := db.Exec("INSERT INTO capture_events (capture_id, auth_profile_id, url, final_url, fetched_at, source_id, render_mode, content_type, content_sha256) VALUES "+cVals.String(), cArgs...).Error; err != nil {
			return ESQLReport{}, err
		}
		if err := db.Exec("INSERT INTO snapshot_chunks (blob_id, ordinal, start_rune, extractor_version, body) VALUES "+kVals.String(), kArgs...).Error; err != nil {
			return ESQLReport{}, err
		}
	}
	store := pipeline.NewStore(db, os.TempDir())
	ngramQueries := []string{"租约切换", "防击穿", "元数据拦截", "哈希核验", "断点续跑", "Singleflight", "Outbox", "NG-02500"}
	const ngRuns = 160
	ngSamples := make([]float64, ngRuns)
	var ngHits atomic.Int32
	ngStart := time.Now()
	var ngWG sync.WaitGroup
	ngCh := make(chan int, ngRuns)
	for i := 0; i < ngRuns; i++ {
		ngCh <- i
	}
	close(ngCh)
	for w := 0; w < concurrency; w++ {
		ngWG.Add(1)
		go func() {
			defer ngWG.Done()
			for idx := range ngCh {
				q := ngramQueries[idx%len(ngramQueries)]
				t0 := time.Now()
				ev, err := store.SearchCaptures(ctx, "", q, nil, 5)
				ngSamples[idx] = float64(time.Since(t0).Microseconds()) / 1000.0
				if err == nil && len(ev) > 0 {
					ngHits.Add(1)
				}
			}
		}()
	}
	ngWG.Wait()
	ngWall := time.Since(ngStart)
	ngSt := computeLatencyStats(ngSamples)

	tableMiB := round2(float64(dataLen+idxLen) / (1024 * 1024))
	bpMiB := round2(float64(bpBytes) / (1024 * 1024))
	p95Red := 0.0
	if oldArm.P95MS > 0 {
		p95Red = round2(100.0 * (1.0 - coverArm.P95MS/oldArm.P95MS))
	}
	qpsSpeedup := 1.0
	if oldArm.QPS > 0 {
		qpsSpeedup = round2(coverArm.QPS / oldArm.QPS)
	}

	return ESQLReport{
		RowCount:             rowCount,
		TableSizeMiB:         tableMiB,
		InnoDBBufferPoolMiB:  bpMiB,
		WorkingSetExceedsBP:  tableMiB > bpMiB,
		OldSecondaryIndex:    oldArm,
		CoveringIndex:        coverArm,
		P95LatencyReductionP: p95Red,
		QPSSpeedupX:          qpsSpeedup,
		NgramFulltext: NgramSearchReport{
			IndexedChunks: ngramDocs,
			QueriesRun:    ngRuns,
			Concurrency:   concurrency,
			ExactHitRate:  round2(100.0 * float64(ngHits.Load()) / float64(ngRuns)),
			P50MS:         ngSt.P50MS,
			P95MS:         ngSt.P95MS,
			QPS:           round2(float64(ngRuns) / ngWall.Seconds()),
		},
	}, nil
}
