package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/engine"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/probe"
	"gorelay/internal/programrunner"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/worker"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type ServiceConfig struct {
	RunnerURL         string
	RunnerToken       string
	CheckpointBaseURL string // Internal worker callback base URL for remote lua-runner containers.
	RespectRobots     bool
	SnapshotDir       string
	ExecuteLua        programrunner.Executor
	SearchProvider    SearchProvider
}

type dedupFlight struct {
	done   chan struct{}
	taskID uint64
	found  bool
	err    error
}

type taskWaiter struct {
	done chan struct{}
}

type Service struct {
	DB           *gorm.DB
	Cfg          ServiceConfig
	SafeClient   *fetchgov.SafeClient
	Prober       *probe.Prober
	Pipeline     *pipeline.Store
	Runner       *programrunner.RunnerClient
	Hub          *CheckpointHub
	fetchFlights singleflight.Group
	// InlineExec optionally simulates publisher+worker delivery synchronously in tests/single-process mode.
	InlineExec func(context.Context, uint64) error
	luaLimits  engine.ProgramLimits
	canaryMu   sync.Mutex
	canaryStop context.CancelFunc

	// In-process singleflight coalescing for dedupKey admission + shared per-taskID pollers.
	dedupMu      sync.Mutex
	dedupFlights map[string]*dedupFlight

	waitMu      sync.Mutex
	taskWaiters map[uint64]*taskWaiter

	trialMu sync.Mutex
	trials  map[string]deployTrial

	// Immutable version input-schema & version-stamped latest-job metadata caches.
	metaMu       sync.RWMutex
	verInputs    map[string]versionInput
	latestJobIDs map[string]uint64

	// Non-blocking coalesced cache-hit telemetry flusher (removes hot-row write locks from read path).
	teleMu         sync.Mutex
	pendingReuse   map[string]int
	pendingMetrics []ExecutionMetric
	teleFlushing   bool
	teleWG         sync.WaitGroup
}

// WaitTelemetry blocks until any in-flight coalesced telemetry batch finishes flushing.
func (s *Service) WaitTelemetry() {
	if s == nil {
		return
	}
	s.teleWG.Wait()
}

type versionInput struct {
	schema      string
	authProfile string
}

func (s *Service) getVersionInput(ctx context.Context, sourceID string, version int) (versionInput, error) {
	key := fmt.Sprintf("%s:%d", sourceID, version)
	s.metaMu.RLock()
	if input, ok := s.verInputs[key]; ok {
		s.metaMu.RUnlock()
		return input, nil
	}
	s.metaMu.RUnlock()

	var ver ConnectorVersion
	if err := s.DB.WithContext(ctx).Select("input_schema, auth_profile_ref").First(&ver, "source_id = ? AND version = ?", sourceID, version).Error; err != nil {
		return versionInput{}, err
	}
	input := versionInput{schema: ver.InputSchema, authProfile: fetchgov.CanonicalAuthProfileID(ver.AuthProfileRef)}
	s.metaMu.Lock()
	if s.verInputs == nil {
		s.verInputs = make(map[string]versionInput, 32)
	}
	if len(s.verInputs) >= 256 {
		for k := range s.verInputs {
			delete(s.verInputs, k)
			break
		}
	}
	s.verInputs[key] = input
	s.metaMu.Unlock()
	return input, nil
}

func (s *Service) getLatestSucceededJobID(ctx context.Context, sourceID, versionStamp string) uint64 {
	key := sourceID + "|" + versionStamp
	s.metaMu.RLock()
	if id, ok := s.latestJobIDs[key]; ok {
		s.metaMu.RUnlock()
		return id
	}
	s.metaMu.RUnlock()

	var latestTask taskmodel.CrawlTask
	_ = s.DB.WithContext(ctx).Select("id").
		Where("source_id = ? AND status = ?", sourceID, taskmodel.StatusSucceeded).
		Order("id DESC").First(&latestTask).Error

	s.metaMu.Lock()
	if s.latestJobIDs == nil {
		s.latestJobIDs = make(map[string]uint64, 32)
	}
	if len(s.latestJobIDs) >= 256 {
		for k := range s.latestJobIDs {
			delete(s.latestJobIDs, k)
			break
		}
	}
	s.latestJobIDs[key] = latestTask.ID
	s.metaMu.Unlock()
	return latestTask.ID
}

func (s *Service) recordCacheHitAsync(sourceID string, jobID uint64, executor string, latencyMS int64, savedRows int) {
	s.teleMu.Lock()
	if s.pendingReuse == nil {
		s.pendingReuse = make(map[string]int, 16)
	}
	s.pendingReuse[sourceID]++
	if len(s.pendingMetrics) < 512 {
		s.pendingMetrics = append(s.pendingMetrics, ExecutionMetric{
			SourceID:  sourceID,
			JobID:     jobID,
			HitType:   HitCacheHit,
			Executor:  executor,
			LatencyMS: latencyMS,
			SavedRows: savedRows,
		})
	}
	if s.teleFlushing {
		s.teleMu.Unlock()
		return
	}
	s.teleFlushing = true
	s.teleWG.Add(1)
	s.teleMu.Unlock()

	go func() {
		defer s.teleWG.Done()
		for {
			time.Sleep(50 * time.Millisecond)
			s.teleMu.Lock()
			reuseBatch := s.pendingReuse
			metricBatch := s.pendingMetrics
			if len(reuseBatch) == 0 && len(metricBatch) == 0 {
				s.teleFlushing = false
				s.teleMu.Unlock()
				return
			}
			s.pendingReuse = nil
			s.pendingMetrics = nil
			s.teleMu.Unlock()

			fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			now := time.Now().UTC()
			for sid, delta := range reuseBatch {
				_ = s.DB.WithContext(fctx).Model(&Connector{}).Where("source_id = ?", sid).
					Updates(map[string]any{"reuse_count": gorm.Expr("reuse_count + ?", delta), "last_used_at": now}).Error
			}
			if len(metricBatch) > 0 {
				_ = s.DB.WithContext(fctx).CreateInBatches(&metricBatch, 100).Error
			}
			cancel()
		}
	}()
}

func Migrate(db *gorm.DB) error {
	return repository.AutoMigrate(db, &Connector{}, &ConnectorVersion{}, &DriftEvent{}, &ExecutionMetric{}, &CanaryCheckRun{})
}

func NewService(db *gorm.DB, gov *fetchgov.SafeClient, pipe *pipeline.Store, cfg ServiceConfig) (*Service, error) {
	if db == nil {
		return nil, fmt.Errorf("connector DB is required")
	}
	if gov == nil {
		var err error
		gcfg := fetchgov.DefaultConfig()
		gcfg.RespectRobots = cfg.RespectRobots
		gov, err = fetchgov.NewSafeClient(gcfg)
		if err != nil {
			return nil, err
		}
	}
	if pipe == nil {
		pipe = pipeline.NewStore(db, cfg.SnapshotDir)
	}
	var rc *programrunner.RunnerClient
	if cfg.RunnerURL != "" && cfg.RunnerToken != "" {
		var err error
		rc, err = programrunner.NewRunnerClient(cfg.RunnerURL, cfg.RunnerToken)
		if err != nil {
			return nil, err
		}
	}
	return &Service{
		DB:         db,
		Cfg:        cfg,
		SafeClient: gov,
		Prober:     probe.NewProber(gov),
		Pipeline:   pipe,
		Runner:     rc,
		Hub:        NewCheckpointHub(),
		luaLimits: engine.ProgramLimits{
			Timeout:        45 * time.Second,
			MaxRequests:    30,
			MaxBytes:       int64(fetchgov.DefaultMaxBodyBytes),
			MaxItems:       1000,
			MaxOutputBytes: 4 * 1024 * 1024,
		},
	}, nil
}

type ListSourcesInput struct {
	SourceID        string
	Domain          string
	URL             string
	Keyword         string
	Kind            string
	FreshnessTTLSec int
	Cursor          string
	PageSize        int
}

type ConnectorView struct {
	SourceID            string     `json:"source_id"`
	Kind                string     `json:"kind"`
	Executor            string     `json:"executor"`
	Domain              string     `json:"domain"`
	URLPattern          string     `json:"url_pattern"`
	Description         string     `json:"description"`
	ActiveVersion       int        `json:"active_version"`
	Status              string     `json:"status"`
	ReuseCount          int        `json:"reuse_count"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	LastVerifiedAt      *time.Time `json:"last_verified_at,omitempty"`
	LastDriftReason     string     `json:"last_drift_reason,omitempty"`
	LastCanaryStatus    string     `json:"last_canary_status,omitempty"`
	LastCanaryAt        *time.Time `json:"last_canary_at,omitempty"`
	LastCanaryError     string     `json:"last_canary_error,omitempty"`
	FreshCacheAvailable bool       `json:"fresh_cache_available,omitempty"`
	CachedRecords       int64      `json:"cached_records,omitempty"`
	InputSchema         any        `json:"input_schema,omitempty"`
	OutputSchema        any        `json:"output_schema,omitempty"`
}

type ListSourcesPage struct {
	Connectors []ConnectorView `json:"connectors"`
	Total      int64           `json:"total"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

func (s *Service) ListSources(ctx context.Context, in ListSourcesInput) (ListSourcesPage, error) {
	if in.PageSize <= 0 || in.PageSize > 50 {
		in.PageSize = 20
	}
	q := s.DB.WithContext(ctx).Model(&Connector{})
	if in.SourceID != "" {
		if err := s.AuthorizeSource(ctx, in.SourceID); err != nil {
			return ListSourcesPage{}, err
		}
		q = q.Where("source_id = ?", in.SourceID)
	}
	if caller, limited := contract.CallerFromContext(ctx); limited {
		q = q.Where(`EXISTS (SELECT 1 FROM connector_versions AS v
			WHERE v.source_id = connectors.source_id AND v.version = connectors.active_version)
			AND NOT EXISTS (SELECT 1 FROM connector_versions AS v
			WHERE v.source_id = connectors.source_id AND COALESCE(LOWER(v.auth_profile_ref), '') NOT IN ?)`, caller.AllowedProfiles)
	}
	domain := strings.ToLower(strings.TrimSpace(in.Domain))
	if domain == "" && strings.TrimSpace(in.URL) != "" {
		if u, err := url.Parse(in.URL); err == nil {
			domain = strings.ToLower(u.Hostname())
		}
	}
	if domain != "" {
		q = q.Where("domain = ?", domain)
	}
	if strings.TrimSpace(in.Kind) != "" {
		q = q.Where("kind = ?", strings.TrimSpace(in.Kind))
	}
	if kw := strings.TrimSpace(in.Keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("(source_id LIKE ? OR description LIKE ? OR url_pattern LIKE ?)", like, like, like)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return ListSourcesPage{}, err
	}
	offset := 0
	if in.Cursor != "" {
		if v, err := strconv.Atoi(in.Cursor); err == nil && v >= 0 {
			offset = v
		}
	}
	var rows []Connector
	if err := q.Order("reuse_count DESC, updated_at DESC").Offset(offset).Limit(in.PageSize).Find(&rows).Error; err != nil {
		return ListSourcesPage{}, err
	}

	now := time.Now().UTC()
	cachedCounts := make(map[string]int64, len(rows))
	activeVersions := make(map[string]ConnectorVersion, len(rows))
	latestCanary := make(map[string]CanaryCheckRun, len(rows))
	if len(rows) > 0 {
		ids := make([]string, 0, len(rows))
		wantedVer := make(map[string]int, len(rows))
		for _, c := range rows {
			ids = append(ids, c.SourceID)
			wantedVer[c.SourceID] = c.ActiveVersion
		}
		type countRow struct {
			SourceID string
			Cnt      int64
		}
		var counts []countRow
		if err := s.DB.WithContext(ctx).Model(&pipeline.SourceRecord{}).
			Select("source_id, COUNT(*) AS cnt").
			Where("source_id IN ? AND is_current = ?", ids, true).
			Group("source_id").Scan(&counts).Error; err == nil {
			for _, cr := range counts {
				cachedCounts[cr.SourceID] = cr.Cnt
			}
		}
		var vers []ConnectorVersion
		if err := s.DB.WithContext(ctx).
			Select("source_id, version, input_schema, output_schema").
			Where("source_id IN ?", ids).Find(&vers).Error; err == nil {
			for _, v := range vers {
				if wantedVer[v.SourceID] == v.Version {
					activeVersions[v.SourceID] = v
				}
			}
		}
		var canaries []CanaryCheckRun
		if err := s.DB.WithContext(ctx).
			Where("source_id IN ?", ids).
			Order("id DESC").
			Limit(len(ids) * 4).
			Find(&canaries).Error; err == nil {
			for _, run := range canaries {
				if _, seen := latestCanary[run.SourceID]; !seen {
					latestCanary[run.SourceID] = run
				}
			}
		}
	}
	out := ListSourcesPage{Connectors: make([]ConnectorView, 0, len(rows)), Total: total}
	for _, c := range rows {
		view := ConnectorView{
			SourceID:            c.SourceID,
			Kind:                c.Kind,
			Executor:            c.Executor,
			Domain:              c.Domain,
			URLPattern:          c.URLPattern,
			Description:         c.Description,
			ActiveVersion:       c.ActiveVersion,
			Status:              c.Status,
			ReuseCount:          c.ReuseCount,
			ConsecutiveFailures: c.ConsecutiveFailures,
			LastVerifiedAt:      c.LastVerifiedAt,
			LastDriftReason:     c.LastDriftReason,
			CachedRecords:       cachedCounts[c.SourceID],
		}
		if run, ok := latestCanary[c.SourceID]; ok {
			t := run.CheckedAt
			view.LastCanaryStatus = run.Status
			view.LastCanaryAt = &t
			view.LastCanaryError = run.Error
		}
		if in.FreshnessTTLSec > 0 && c.Status == StatusActive && c.LastVerifiedAt != nil {
			if now.Sub(*c.LastVerifiedAt) <= time.Duration(in.FreshnessTTLSec)*time.Second {
				view.FreshCacheAvailable = true
			}
		}
		if ver, ok := activeVersions[c.SourceID]; ok {
			if ver.InputSchema != "" {
				var m any
				if json.Unmarshal([]byte(ver.InputSchema), &m) == nil {
					view.InputSchema = m
				}
			}
			if ver.OutputSchema != "" {
				var m any
				if json.Unmarshal([]byte(ver.OutputSchema), &m) == nil {
					view.OutputSchema = m
				}
			}
		}
		out.Connectors = append(out.Connectors, view)
	}
	if int64(offset+len(rows)) < total {
		out.NextCursor = strconv.Itoa(offset + len(rows))
	}
	return out, nil
}

type DeployAndRunInput struct {
	SourceID     string                           `json:"source_id"`
	Kind         string                           `json:"kind"`     // data | discovery
	Executor     string                           `json:"executor"` // http_api | lua_sandbox
	Description  string                           `json:"description"`
	TargetURL    string                           `json:"target_url"`
	SpecOrCode   string                           `json:"spec_or_code"`
	InputSchema  json.RawMessage                  `json:"input_schema,omitempty"`
	OutputSchema json.RawMessage                  `json:"output_schema"`
	Params       map[string]any                   `json:"params,omitempty"`
	AuthProfile  string                           `json:"auth_profile,omitempty"`
	WaitMS       int                              `json:"wait_ms,omitempty"`
	RollbackTo   int                              `json:"rollback_to,omitempty"`
	Query        *pipeline.RecordQuery            `json:"query,omitempty"`
	Queries      map[string]*pipeline.RecordQuery `json:"queries,omitempty"`
	DryRun       bool                             `json:"-"`
	UseTrial     bool                             `json:"-"`
	ProbeRef     string                           `json:"-"`
}

type RunConnectorInput struct {
	SourceID        string                           `json:"source_id"`
	TargetURL       string                           `json:"target_url,omitempty"`
	Params          map[string]any                   `json:"params,omitempty"`
	FreshnessTTLSec int                              `json:"freshness_ttl,omitempty"`
	Cursor          string                           `json:"cursor,omitempty"`
	WaitMS          int                              `json:"wait_ms,omitempty"`
	ForceRefresh    bool                             `json:"force_refresh,omitempty"`
	Query           *pipeline.RecordQuery            `json:"query,omitempty"`
	Queries         map[string]*pipeline.RecordQuery `json:"queries,omitempty"`
	RequireJob      bool                             `json:"-"`
}

type ExecutionResponse struct {
	JobID            uint64                   `json:"job_id,omitempty"`
	SourceID         string                   `json:"source_id"`
	Version          int                      `json:"version,omitempty"`
	ActiveVersion    int                      `json:"active_version,omitempty"`
	Executor         string                   `json:"executor,omitempty"`
	Status           string                   `json:"status"` // succeeded | queued | running | failed | cancelled | degraded | cache_hit
	HitType          string                   `json:"hit_type,omitempty"`
	Terminal         bool                     `json:"terminal"`
	Deduplicated     bool                     `json:"deduplicated,omitempty"`
	LatencyMS        int64                    `json:"latency_ms,omitempty"`
	RecordsSaved     int                      `json:"records_saved,omitempty"`
	IntactCachedRows int64                    `json:"intact_cached_rows,omitempty"`
	Data             *pipeline.DeliveredPage  `json:"data,omitempty"`
	Drift            *pipeline.DriftDiagnosis `json:"drift,omitempty"`
	Error            string                   `json:"error,omitempty"`
	DryRun           bool                     `json:"dry_run,omitempty"`
	OK               bool                     `json:"ok,omitempty"`
	SampleRows       []map[string]any         `json:"sample_rows,omitempty"`
	RowsCount        int                      `json:"rows_count,omitempty"`
	HTMLExcerpt      string                   `json:"-"`
}

func (s *Service) DeployAndRun(ctx context.Context, in DeployAndRunInput, baseURL string) (ExecutionResponse, error) {
	if err := contract.AuthorizeWrite(ctx); err != nil {
		return ExecutionResponse{}, err
	}
	in.SourceID = strings.TrimSpace(in.SourceID)
	in.AuthProfile = fetchgov.CanonicalAuthProfileID(in.AuthProfile)
	if in.SourceID == "" {
		return ExecutionResponse{}, fmt.Errorf("source_id is required")
	}
	if err := contract.AuthorizeProfile(ctx, in.AuthProfile); err != nil && in.RollbackTo == 0 {
		return ExecutionResponse{}, err
	}
	if err := authorizeSourceProfiles(s.DB.WithContext(ctx), ctx, in.SourceID, true); err != nil {
		return ExecutionResponse{}, err
	}
	if in.RollbackTo > 0 {
		if in.DryRun {
			return ExecutionResponse{}, fmt.Errorf("rollback_to requires dry_run=false")
		}
		if err := s.RollbackVersion(ctx, in.SourceID, in.RollbackTo); err != nil {
			return ExecutionResponse{}, err
		}
		return s.RunConnector(ctx, RunConnectorInput{
			SourceID:     in.SourceID,
			TargetURL:    in.TargetURL,
			Params:       in.Params,
			WaitMS:       in.WaitMS,
			ForceRefresh: true,
			Query:        in.Query,
			Queries:      in.Queries,
		}, baseURL)
	}

	if in.Kind == "" {
		in.Kind = KindData
	}
	if in.Kind != KindData && in.Kind != KindDiscovery {
		return ExecutionResponse{}, fmt.Errorf("kind must be data or discovery")
	}
	if in.Executor != ExecutorHTTPAPI && in.Executor != ExecutorLuaSandbox {
		return ExecutionResponse{}, fmt.Errorf("executor must be http_api or lua_sandbox")
	}
	if strings.TrimSpace(in.SpecOrCode) == "" {
		return ExecutionResponse{}, fmt.Errorf("spec_or_code is required")
	}

	normOutJSON, parsedOut, err := contract.NormalizeOutputSchema(in.OutputSchema)
	if err != nil {
		return ExecutionResponse{}, err
	}
	normInJSON, err := contract.NormalizeParameterContract(in.InputSchema, in.Params)
	if err != nil {
		return ExecutionResponse{}, err
	}
	parameterized := in.Kind == KindDiscovery || len(in.Params) > 0 || contract.HasDeclaredParameters([]byte(normInJSON))
	allowLegalEmpty := parameterized && parsedOut.MinRows == 0

	targetURL := strings.TrimSpace(in.TargetURL)
	var spec APISpec
	if in.Executor == ExecutorHTTPAPI {
		if err := json.Unmarshal([]byte(in.SpecOrCode), &spec); err != nil {
			return ExecutionResponse{}, fmt.Errorf("invalid APISpec JSON: %w", err)
		}
		if spec.URLTemplate == "" {
			spec.URLTemplate = targetURL
		}
		if targetURL == "" {
			targetURL = spec.URLTemplate
		}
		if b, mErr := json.Marshal(spec); mErr == nil {
			in.SpecOrCode = string(b)
		}
	}
	if in.Executor == ExecutorLuaSandbox && targetURL == "" {
		return ExecutionResponse{}, fmt.Errorf("target_url is required for lua_sandbox")
	}
	targetURL, err = s.SafeClient.ScopedTarget(targetURL, in.AuthProfile)
	if err != nil {
		return ExecutionResponse{}, err
	}

	var expectedVersion int
	var trial trialOutcome
	var trialKey string
	var reuse bool
	if in.UseTrial || in.DryRun {
		trialKey = contract.HashJSON([]any{in.SourceID, in.Kind, in.Executor, targetURL, in.SpecOrCode, normInJSON, normOutJSON, in.Params, in.AuthProfile, in.ProbeRef})
		if saved, ok := s.loadDeployTrial(trialKey); ok && !in.DryRun {
			trial, expectedVersion, reuse = saved.outcome, saved.version, true
		} else {
			var current Connector
			dbErr := s.DB.WithContext(ctx).Select("active_version").Take(&current, "source_id = ?", in.SourceID).Error
			if dbErr != nil && !errors.Is(dbErr, gorm.ErrRecordNotFound) {
				return ExecutionResponse{}, dbErr
			}
			expectedVersion = current.ActiveVersion
		}
	}
	if !reuse {
		var seed *acquisition.Response
		if in.ProbeRef != "" {
			var probeCandidates []string
			if strings.TrimSpace(targetURL) != "" {
				probeCandidates = append(probeCandidates, targetURL)
			}
			if in.Executor == ExecutorHTTPAPI {
				startPage := 1
				if spec.StartPage != nil && *spec.StartPage >= 0 {
					startPage = *spec.StartPage
				}
				if expanded, expErr := buildAPIURL(spec, in.Params, apiCursorState{Page: startPage}); expErr == nil && expanded != "" {
					probeCandidates = append(probeCandidates, expanded)
				}
				if rawExpanded := expandTemplate(spec.URLTemplate, in.Params, apiCursorState{Page: startPage}, spec.Pagination, true); rawExpanded != "" && len(findUnresolvedPlaceholders(rawExpanded)) == 0 {
					probeCandidates = append(probeCandidates, rawExpanded)
				}
			}
			cached, probedURL, ok := s.Prober.LookupReferenceAny(in.ProbeRef, in.AuthProfile, probeCandidates...)
			if !ok {
				if probedURL != "" {
					return ExecutionResponse{}, fmt.Errorf("probe_ref target_url mismatch: probed %q does not match deploy target %q (pass matching target_url/params or omit probe_ref)", probedURL, targetURL)
				}
				return ExecutionResponse{}, fmt.Errorf("probe_ref expired or does not match auth_profile (re-run gorelay_probe or omit probe_ref)")
			}
			seed = &cached
		}
		trialCtx := ctx
		if in.DryRun {
			trialTimeout := 15 * time.Second
			if in.WaitMS > 0 {
				trialTimeout = time.Duration(in.WaitMS) * time.Millisecond
			}
			if trialTimeout > 30*time.Second {
				trialTimeout = 30 * time.Second
			}
			var cancel context.CancelFunc
			trialCtx, cancel = context.WithTimeout(ctx, trialTimeout)
			defer cancel()
		}
		if in.Executor == ExecutorHTTPAPI {
			trial, err = s.validateAPITrial(trialCtx, spec, withOptionalSchemaDefaults(normInJSON, in.Params), in.AuthProfile, parsedOut, allowLegalEmpty, targetURL, seed)
		} else {
			trial, err = s.validateLuaTrial(trialCtx, targetURL, in.SpecOrCode, in.Params, in.AuthProfile, parsedOut, allowLegalEmpty, seed, in.UseTrial)
		}
		if err != nil {
			res := s.intactStateResponse(ctx, in.SourceID, "failed", err.Error())
			res.Drift = trial.Drift
			if in.DryRun {
				res.HTMLExcerpt = trialHTMLExcerpt(trial.Evidence)
			}
			return res, fmt.Errorf("trial validation failed (connector not published): %w", err)
		}
	}
	if in.DryRun {
		s.storeDeployTrial(trialKey, expectedVersion, trial)
		return trial.preview(in.SourceID, in.Executor, parsedOut), nil
	}

	urlPattern := targetURL
	if in.Executor == ExecutorHTTPAPI && strings.TrimSpace(spec.URLTemplate) != "" {
		if scopedTpl, scopeErr := s.SafeClient.ScopedTarget(strings.TrimSpace(spec.URLTemplate), in.AuthProfile); scopeErr == nil {
			urlPattern = scopedTpl
		}
	}
	var domain string
	if u, uErr := url.Parse(urlPattern); uErr == nil {
		domain = strings.ToLower(u.Hostname())
	}

	params := in.Params
	if params == nil {
		params = map[string]any{}
	}
	paramsRaw, err := json.Marshal(params)
	if err != nil {
		return ExecutionResponse{}, err
	}

	hitType := HitColdBuild
	var publishedVersion int
	var jobID uint64
	var hasRemainingPages bool
	now := time.Now().UTC()

	var stagedCaptures []pipeline.StagedCapture
	if in.UseTrial {
		stagedCaptures, err = s.Pipeline.StageCaptureEvidence(ctx, in.AuthProfile, targetURL, trial.Evidence)
		if err != nil {
			return ExecutionResponse{}, err
		}
	}
	var redundantBlobKeys []string

	err = s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing Connector
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&existing, "source_id = ?", in.SourceID).Error
		if err == nil {
			if authErr := authorizeSourceProfiles(tx, ctx, in.SourceID, false); authErr != nil {
				return authErr
			}
		}
		if (err == nil || errors.Is(err, gorm.ErrRecordNotFound)) && in.UseTrial && existing.ActiveVersion != expectedVersion {
			return fmt.Errorf("active version changed from %d to %d; rerun dry_run", expectedVersion, existing.ActiveVersion)
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			publishedVersion = 1
			c := Connector{
				SourceID:       in.SourceID,
				Kind:           in.Kind,
				Executor:       in.Executor,
				Domain:         domain,
				URLPattern:     urlPattern,
				Description:    in.Description,
				ActiveVersion:  publishedVersion,
				Status:         StatusActive,
				LastParamsJSON: sanitizeStorableParamsJSON(params),
				LastVerifiedAt: &now,
				LastUsedAt:     &now,
			}
			if err := tx.Create(&c).Error; err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else {
			var maxVersion int
			if err := tx.Model(&ConnectorVersion{}).Where("source_id = ?", in.SourceID).Select("COALESCE(MAX(version), 0)").Scan(&maxVersion).Error; err != nil {
				return err
			}
			publishedVersion = maxVersion + 1
			if existing.Status == StatusDegraded {
				hitType = HitRepair
				_ = tx.Model(&DriftEvent{}).
					Where("source_id = ? AND resolved_by_version = 0", in.SourceID).
					Update("resolved_by_version", publishedVersion).Error
			}
			updates := map[string]any{
				"kind":                 in.Kind,
				"executor":             in.Executor,
				"domain":               domain,
				"url_pattern":          urlPattern,
				"description":          chooseNonEmpty(in.Description, existing.Description),
				"active_version":       publishedVersion,
				"status":               StatusActive,
				"consecutive_failures": 0,
				"last_drift_reason":    "",
				"last_verified_at":     now,
				"last_used_at":         now,
			}
			if storedParams := sanitizeStorableParamsJSON(params); storedParams != "" {
				updates["last_params_json"] = storedParams
			}
			if err := tx.Model(&Connector{}).Where("source_id = ?", in.SourceID).Updates(updates).Error; err != nil {
				return err
			}
		}

		ver := ConnectorVersion{
			SourceID:         in.SourceID,
			Version:          publishedVersion,
			Executor:         in.Executor,
			ArtifactHash:     contract.HashJSON([]any{in.Executor, in.SpecOrCode, normInJSON, normOutJSON}),
			SpecOrCode:       in.SpecOrCode,
			TargetURL:        urlPattern,
			PrimaryResponse:  in.UseTrial && in.Executor == ExecutorLuaSandbox,
			UseCaptureEvents: in.UseTrial,
			InputSchema:      normInJSON,
			OutputSchema:     normOutJSON,
			AuthProfileRef:   in.AuthProfile,
		}
		if err := tx.Create(&ver).Error; err != nil {
			return err
		}

		// Promote validated trial page-1 data atomically so DeployAndRun NEVER
		// double-fetches page 1 from upstream.
		var cpJSON string
		if trial.NextCursor != nil {
			hasRemainingPages = true
			if rawCP, mErr := json.Marshal(trial.NextCursor); mErr == nil {
				cpJSON = string(rawCP)
			}
		}
		dedupKey := executionKeys(in.SourceID, publishedVersion, urlPattern, in.AuthProfile, params)[0]
		taskRow := taskmodel.CrawlTask{
			RequestKey:       "conn:" + contract.RandomToken(),
			TraceID:          contract.TraceIDFromContext(ctx),
			URL:              urlPattern,
			SourceID:         in.SourceID,
			ConnectorVersion: publishedVersion,
			Executor:         in.Executor,
			ActiveDedupKey:   dedupKey,
			ParamsJSON:       string(paramsRaw),
			CheckpointJSON:   cpJSON,
			HitType:          hitType,
			HitsTracked:      true,
			LatencyMS:        trial.LatencyMS,
			Status:           taskmodel.StatusQueued,
			QueuedAt:         &now,
		}
		if !hasRemainingPages {
			taskRow.Status = taskmodel.StatusSucceeded
			taskRow.StartedAt = &now
			taskRow.FinishedAt = &now
		} else {
			dk := dedupKey
			taskRow.InflightDedupKey = &dk
		}
		if err := tx.Create(&taskRow).Error; err != nil {
			return err
		}
		jobID = taskRow.ID

		ingestRes, err := s.Pipeline.IngestBatchTx(ctx, tx, pipeline.IngestInput{
			SourceID:         in.SourceID,
			ConnectorVersion: publishedVersion,
			JobID:            taskRow.ID,
			OutputSchema:     parsedOut,
			Records:          trial.Rows,
			Evidence:         trial.Evidence,
			AllowEmptyBatch:  allowLegalEmpty,
			RequireNonEmpty:  !allowLegalEmpty,
			SkipMinRows:      hasRemainingPages,
			StageOnly:        hasRemainingPages,
			TargetURL:        targetURL,
			AuthProfileID:    in.AuthProfile,
			UseCaptureEvents: in.UseTrial,
			StagedCaptures:   stagedCaptures,
		})
		if err != nil {
			return err
		}
		redundantBlobKeys = append(redundantBlobKeys, ingestRes.RedundantBlobKeys...)
		jobRowCount := effectiveJobRows(ingestRes)
		if err := tx.Model(&taskmodel.CrawlTask{}).Where("id = ?", taskRow.ID).
			Update("records_saved", jobRowCount).Error; err != nil {
			return err
		}

		if !hasRemainingPages {
			return tx.Create(&ExecutionMetric{
				SourceID:  in.SourceID,
				JobID:     taskRow.ID,
				HitType:   hitType,
				Executor:  in.Executor,
				LatencyMS: trial.LatencyMS,
				SavedRows: jobRowCount,
			}).Error
		}

		// Multi-page connector: enqueue outbox so Worker resumes cleanly from page 2.
		outbox := taskmodel.TaskOutbox{TaskID: taskRow.ID, DispatchAttempt: taskRow.DispatchAttempt}
		return tx.Create(&outbox).Error
	})
	if err != nil {
		s.Pipeline.CleanupStagedCaptures(ctx, stagedCaptures)
		return ExecutionResponse{}, err
	}
	s.Pipeline.RemoveRedundantBlobKeys(ctx, redundantBlobKeys)
	if in.UseTrial {
		s.trialMu.Lock()
		delete(s.trials, trialKey)
		s.trialMu.Unlock()
	}

	if !hasRemainingPages {
		return s.BuildJobResponseWithDelivery(ctx, jobID, "", baseURL, in.Query, in.Queries, false)
	}
	if s.InlineExec != nil {
		if execErr := s.InlineExec(ctx, jobID); execErr != nil {
			return s.BuildJobResponseWithDelivery(ctx, jobID, "", baseURL, in.Query, in.Queries, false)
		}
	}
	return s.waitForTask(ctx, jobID, in.WaitMS, baseURL, in.Query, in.Queries)
}

func (s *Service) RollbackVersion(ctx context.Context, sourceID string, targetVersion int) error {
	if err := s.AuthorizeSource(ctx, sourceID); err != nil {
		return err
	}
	var ver ConnectorVersion
	if err := s.DB.WithContext(ctx).First(&ver, "source_id = ? AND version = ?", sourceID, targetVersion).Error; err != nil {
		return fmt.Errorf("target version %d for %q not found: %w", targetVersion, sourceID, err)
	}
	updates := map[string]any{
		"executor":             ver.Executor,
		"active_version":       targetVersion,
		"status":               StatusActive,
		"consecutive_failures": 0,
		"last_drift_reason":    "",
	}
	if ver.TargetURL != "" {
		updates["url_pattern"] = ver.TargetURL
		if u, err := url.Parse(ver.TargetURL); err == nil {
			updates["domain"] = strings.ToLower(u.Hostname())
		}
	}
	query := s.DB.WithContext(ctx).Model(&Connector{}).Where("source_id = ?", sourceID)
	if caller, limited := contract.CallerFromContext(ctx); limited {
		query = query.Where(`NOT EXISTS (SELECT 1 FROM connector_versions AS v
			WHERE v.source_id = connectors.source_id AND COALESCE(LOWER(v.auth_profile_ref), '') NOT IN ?)`, caller.AllowedProfiles)
	}
	res := query.Updates(updates)
	if _, limited := contract.CallerFromContext(ctx); limited && res.Error == nil && res.RowsAffected == 0 {
		return contract.ErrForbidden
	}
	if res.Error == nil && s.Pipeline != nil {
		s.Pipeline.InvalidateSourceCache(sourceID)
	}
	return res.Error
}

func (s *Service) RunConnector(ctx context.Context, in RunConnectorInput, baseURL string) (ExecutionResponse, error) {
	if err := contract.AuthorizeWrite(ctx); err != nil {
		return ExecutionResponse{}, err
	}
	start := time.Now()
	if err := s.AuthorizeSource(ctx, in.SourceID); err != nil {
		return ExecutionResponse{}, err
	}
	var conn Connector
	if err := s.DB.WithContext(ctx).First(&conn, "source_id = ?", strings.TrimSpace(in.SourceID)).Error; err != nil {
		return ExecutionResponse{}, fmt.Errorf("connector %q not found: %w", in.SourceID, err)
	}
	if conn.Status == StatusDisabled {
		return ExecutionResponse{}, fmt.Errorf("connector %q is disabled", conn.SourceID)
	}
	version, err := s.getVersionInput(ctx, conn.SourceID, conn.ActiveVersion)
	if err != nil {
		return ExecutionResponse{}, err
	}
	if err := contract.AuthorizeProfile(ctx, version.authProfile); err != nil {
		return ExecutionResponse{}, err
	}
	if err := contract.ValidateParameters(version.schema, in.Params); err != nil {
		return ExecutionResponse{}, err
	}
	targetURL := strings.TrimSpace(in.TargetURL)
	urlOverridden := targetURL != "" && targetURL != conn.URLPattern
	if targetURL == "" {
		targetURL = conn.URLPattern
	}
	targetURL, err = s.SafeClient.ScopedTarget(targetURL, version.authProfile)
	if err != nil {
		return ExecutionResponse{}, err
	}

	params := in.Params
	if params == nil {
		params = map[string]any{}
	}
	parameterized := in.RequireJob || conn.Kind == KindDiscovery || len(params) > 0 || contract.HasDeclaredParameters([]byte(version.schema))
	keys := executionKeys(conn.SourceID, conn.ActiveVersion, targetURL, version.authProfile, params)

	// Fast Cache Hit path when requested freshness TTL is satisfied, target_url is not overridden, and source is healthy.
	if !in.ForceRefresh && !urlOverridden && in.FreshnessTTLSec > 0 && conn.Status == StatusActive && conn.LastVerifiedAt != nil {
		versionStamp := fmt.Sprintf("v%d:%d", conn.ActiveVersion, conn.LastVerifiedAt.UnixNano())
		if parameterized {
			var cachedTask taskmodel.CrawlTask
			if s.DB.WithContext(ctx).
				Where("source_id = ? AND connector_version = ? AND active_dedup_key IN ? AND status = ?",
					conn.SourceID, conn.ActiveVersion, keys, taskmodel.StatusSucceeded).
				Order("id DESC").First(&cachedTask).Error == nil {
				ts := cachedTask.FinishedAt
				if ts == nil {
					ts = &cachedTask.UpdatedAt
				}
				if ts != nil && time.Since(*ts) <= time.Duration(in.FreshnessTTLSec)*time.Second {
					paramStamp := fmt.Sprintf("v%d:job%d:%d", conn.ActiveVersion, cachedTask.ID, conn.LastVerifiedAt.UnixNano())
					page, err := s.deliverStoredViewStamped(ctx, conn.SourceID, cachedTask.ID, paramStamp, in.Cursor, baseURL, in.Query, in.Queries, false)
					if err == nil && (cachedTask.HitsTracked || page.Returned > 0 || page.Total > 0 || in.Cursor != "") {
						elapsed := time.Since(start).Milliseconds()
						s.recordCacheHitAsync(conn.SourceID, cachedTask.ID, conn.Executor, elapsed, page.Returned)
						return ExecutionResponse{
							JobID:         cachedTask.ID,
							SourceID:      conn.SourceID,
							Version:       conn.ActiveVersion,
							ActiveVersion: conn.ActiveVersion,
							Executor:      conn.Executor,
							Status:        HitCacheHit,
							HitType:       HitCacheHit,
							Terminal:      true,
							LatencyMS:     elapsed,
							Data:          &page,
						}, nil
					}
				}
			}
		} else if time.Since(*conn.LastVerifiedAt) <= time.Duration(in.FreshnessTTLSec)*time.Second {
			page, err := s.deliverStoredViewStamped(ctx, conn.SourceID, 0, versionStamp, in.Cursor, baseURL, in.Query, in.Queries, false)
			if err == nil && (page.Returned > 0 || page.Total > 0 || in.Cursor != "") {
				latestJobID := s.getLatestSucceededJobID(ctx, conn.SourceID, versionStamp)
				elapsed := time.Since(start).Milliseconds()
				s.recordCacheHitAsync(conn.SourceID, latestJobID, conn.Executor, elapsed, page.Returned)
				return ExecutionResponse{
					JobID:         latestJobID,
					SourceID:      conn.SourceID,
					Version:       conn.ActiveVersion,
					ActiveVersion: conn.ActiveVersion,
					Executor:      conn.Executor,
					Status:        HitCacheHit,
					HitType:       HitCacheHit,
					Terminal:      true,
					LatencyMS:     elapsed,
					Data:          &page,
				}, nil
			}
		}
	}

	if conn.Status == StatusDegraded {
		var drift DriftEvent
		_ = s.DB.WithContext(ctx).Order("id DESC").First(&drift, "source_id = ?", conn.SourceID).Error
		intact := s.countIntactCachedRows(ctx, conn.SourceID)
		return ExecutionResponse{
			SourceID:         conn.SourceID,
			Version:          conn.ActiveVersion,
			ActiveVersion:    conn.ActiveVersion,
			Executor:         conn.Executor,
			Status:           StatusDegraded,
			Terminal:         true,
			IntactCachedRows: intact,
			Error:            conn.LastDriftReason,
			Drift: &pipeline.DriftDiagnosis{
				Code:   drift.Code,
				Reason: drift.Reason,
			},
		}, fmt.Errorf("connector %q is degraded (%s); update api_spec or lua_code with gorelay_deploy, or pass rollback_to", conn.SourceID, conn.LastDriftReason)
	}

	hitType := HitLuaReuse
	if conn.Executor == ExecutorHTTPAPI {
		hitType = HitAPIReuse
	}
	return s.enqueueAndWait(ctx, conn.SourceID, conn.ActiveVersion, conn.Executor, targetURL, params, keys, hitType, in.WaitMS, baseURL, in.Query, in.Queries)
}

func executionKeys(sourceID string, version int, targetURL, profile string, params map[string]any) []string {
	return []string{
		contract.HashJSON([]any{"source", profile, sourceID, version, targetURL, params}),
		contract.HashJSON([]any{sourceID, version, targetURL, params}),
	}
}

func (s *Service) enqueueAndWait(ctx context.Context, sourceID string, version int, executor, targetURL string, params map[string]any, keys []string, hitType string, waitMS int, baseURL string, query *pipeline.RecordQuery, queries map[string]*pipeline.RecordQuery) (ExecutionResponse, error) {
	paramsRaw, err := json.Marshal(params)
	if err != nil {
		return ExecutionResponse{}, err
	}
	dedupKey := keys[0]

	// In-process flight leader collapses concurrent bursts (e.g. 200 callers) to 1 DB lookup+insert
	// without holding a blocking lock across N serialized MySQL SELECTs.
	s.dedupMu.Lock()
	if s.dedupFlights == nil {
		s.dedupFlights = make(map[string]*dedupFlight)
	}
	if active, ok := s.dedupFlights[dedupKey]; ok {
		s.dedupMu.Unlock()
		select {
		case <-active.done:
		case <-ctx.Done():
			return ExecutionResponse{}, ctx.Err()
		}
		if active.err != nil {
			return ExecutionResponse{}, active.err
		}
		res, waitErr := s.waitForTask(ctx, active.taskID, waitMS, baseURL, query, queries)
		res.Deduplicated = true
		return res, waitErr
	}

	flight := &dedupFlight{done: make(chan struct{})}
	s.dedupFlights[dedupKey] = flight
	s.dedupMu.Unlock()

	finishFlight := func() {
		s.dedupMu.Lock()
		if s.dedupFlights[dedupKey] == flight {
			delete(s.dedupFlights, dedupKey)
		}
		s.dedupMu.Unlock()
		close(flight.done)
	}

	admitCtx, admitCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	var existing taskmodel.CrawlTask
	if err := s.DB.WithContext(admitCtx).
		Where("inflight_dedup_key IN ?", keys).
		Order("id DESC").First(&existing).Error; err == nil {
		admitCancel()
		flight.taskID = existing.ID
		flight.found = true
		finishFlight()
		res, waitErr := s.waitForTask(ctx, existing.ID, waitMS, baseURL, query, queries)
		res.Deduplicated = true
		return res, waitErr
	}

	inflightKey := dedupKey
	taskRow := taskmodel.CrawlTask{
		RequestKey:       "conn:" + contract.RandomToken(),
		TraceID:          contract.TraceIDFromContext(ctx),
		URL:              targetURL,
		SourceID:         sourceID,
		ConnectorVersion: version,
		Executor:         executor,
		ActiveDedupKey:   dedupKey,
		InflightDedupKey: &inflightKey,
		ParamsJSON:       string(paramsRaw),
		HitType:          hitType,
		HitsTracked:      true,
	}
	var createErr error
	for attempt := 0; attempt < 3; attempt++ {
		createErr = repository.CreateQueuedCrawlTaskWithOutboxOn(admitCtx, s.DB, &taskRow)
		if createErr == nil || !isDeadlockErr(createErr) {
			break
		}
		select {
		case <-time.After(time.Duration(5*(attempt+1)) * time.Millisecond):
		case <-admitCtx.Done():
			break
		}
	}
	if createErr != nil {
		if isDuplicateKeyErr(createErr) || isDeadlockErr(createErr) {
			var winner taskmodel.CrawlTask
			findErr := s.DB.WithContext(admitCtx).
				Where("inflight_dedup_key = ?", dedupKey).
				Order("id DESC").First(&winner).Error
			if findErr != nil {
				// Winner may have completed between unique-key conflict and fallback lookup.
				findErr = s.DB.WithContext(admitCtx).
					Where("active_dedup_key = ?", dedupKey).
					Order("id DESC").First(&winner).Error
			}
			if findErr == nil && winner.ID > 0 {
				admitCancel()
				flight.taskID = winner.ID
				flight.found = true
				finishFlight()
				res, waitErr := s.waitForTask(ctx, winner.ID, waitMS, baseURL, query, queries)
				res.Deduplicated = true
				return res, waitErr
			}
		}
		admitCancel()
		flight.err = createErr
		finishFlight()
		return ExecutionResponse{}, createErr
	}
	admitCancel()
	flight.taskID = taskRow.ID
	finishFlight()

	if s.InlineExec != nil {
		if execErr := s.InlineExec(ctx, taskRow.ID); execErr != nil {
			return s.BuildJobResponseWithDelivery(ctx, taskRow.ID, "", baseURL, query, queries, false)
		}
	}
	return s.waitForTask(ctx, taskRow.ID, waitMS, baseURL, query, queries)
}

func isDuplicateKeyErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "1062") ||
		strings.Contains(msg, "unique constraint failed")
}

func isDeadlockErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "1213") ||
		strings.Contains(msg, "1205") ||
		strings.Contains(msg, "deadlock found") ||
		strings.Contains(msg, "lock wait timeout")
}

func (s *Service) waitForTask(ctx context.Context, taskID uint64, waitMS int, baseURL string, query *pipeline.RecordQuery, queries map[string]*pipeline.RecordQuery) (ExecutionResponse, error) {
	if waitMS > 0 {
		ch := s.sharedTaskTerminalChan(taskID)
		timer := time.NewTimer(time.Duration(waitMS) * time.Millisecond)
		select {
		case <-ch:
			timer.Stop()
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return s.BuildJobResponseWithDelivery(context.Background(), taskID, "", baseURL, query, queries, false)
		}
	}
	return s.BuildJobResponseWithDelivery(ctx, taskID, "", baseURL, query, queries, false)
}

// sharedTaskTerminalChan shares a single DB status poller across all goroutines
// awaiting the same taskID so N=200 singleflight waiters do not issue N*M MySQL polls.
func (s *Service) sharedTaskTerminalChan(taskID uint64) <-chan struct{} {
	s.waitMu.Lock()
	if s.taskWaiters == nil {
		s.taskWaiters = make(map[uint64]*taskWaiter)
	}
	if w, ok := s.taskWaiters[taskID]; ok {
		s.waitMu.Unlock()
		return w.done
	}
	w := &taskWaiter{done: make(chan struct{})}
	s.taskWaiters[taskID] = w
	s.waitMu.Unlock()

	go func() {
		defer func() {
			s.waitMu.Lock()
			if s.taskWaiters[taskID] == w {
				delete(s.taskWaiters, taskID)
			}
			s.waitMu.Unlock()
			close(w.done)
		}()
		start := time.Now()
		maxWait := 120 * time.Second
		for time.Since(start) < maxWait {
			var cur taskmodel.CrawlTask
			qctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := s.DB.WithContext(qctx).Select("status").First(&cur, taskID).Error
			cancel()
			if err == nil && cur.Status.IsTerminal() {
				return
			}
			if time.Since(start) < 120*time.Millisecond {
				time.Sleep(10 * time.Millisecond)
			} else {
				time.Sleep(25 * time.Millisecond)
			}
		}
	}()
	return w.done
}

func effectiveJobRows(res pipeline.IngestResult) int {
	if res.MatchedRows > 0 {
		return res.MatchedRows
	}
	return res.SavedRows
}

func (s *Service) mergeDeclaredReceiptFields(ctx context.Context, sourceID string, jobID uint64, page *pipeline.DeliveredPage) {
	if page == nil || strings.TrimSpace(sourceID) == "" {
		return
	}
	var version int
	if jobID > 0 {
		var taskRow taskmodel.CrawlTask
		if err := s.DB.WithContext(ctx).Select("connector_version").First(&taskRow, jobID).Error; err == nil {
			version = taskRow.ConnectorVersion
		}
	}
	var ver ConnectorVersion
	q := s.DB.WithContext(ctx).Select("output_schema").Where("source_id = ?", sourceID)
	if version > 0 {
		q = q.Where("version = ?", version)
	} else {
		q = q.Order("version DESC")
	}
	if err := q.First(&ver).Error; err != nil || strings.TrimSpace(ver.OutputSchema) == "" {
		return
	}
	_, schema, err := contract.NormalizeOutputSchema([]byte(ver.OutputSchema))
	if err != nil || len(schema.Fields) == 0 {
		return
	}
	seen := make(map[string]bool, len(page.Fields)+len(schema.Fields))
	for _, f := range page.Fields {
		seen[f] = true
	}
	for _, f := range schema.Fields {
		if f.Name != "" && !seen[f.Name] {
			seen[f.Name] = true
			page.Fields = append(page.Fields, f.Name)
		}
	}
	sort.Strings(page.Fields)
}

func (s *Service) deliverStoredView(ctx context.Context, sourceID string, jobID uint64, cursor, baseURL string, query *pipeline.RecordQuery, queries map[string]*pipeline.RecordQuery, rawPage bool) (pipeline.DeliveredPage, error) {
	return s.deliverStoredViewStamped(ctx, sourceID, jobID, "", cursor, baseURL, query, queries, rawPage)
}

func (s *Service) deliverStoredViewStamped(ctx context.Context, sourceID string, jobID uint64, versionStamp, cursor, baseURL string, query *pipeline.RecordQuery, queries map[string]*pipeline.RecordQuery, rawPage bool) (pipeline.DeliveredPage, error) {
	var (
		page pipeline.DeliveredPage
		err  error
	)
	switch {
	case len(queries) > 0:
		page, err = s.Pipeline.DeliverRecordsMultiQueryStamped(ctx, sourceID, jobID, versionStamp, s.Pipeline.QuerySafetyMaxBytes(), pipeline.DefaultMCPPageSize, baseURL, queries)
	case query != nil && !query.IsEmpty():
		page, err = s.Pipeline.DeliverRecordsPageWithQueryStamped(ctx, sourceID, jobID, versionStamp, cursor, s.Pipeline.QuerySafetyMaxBytes(), pipeline.DefaultMCPPageSize, baseURL, query)
	case rawPage:
		page, err = s.Pipeline.DeliverRecordsPage(ctx, sourceID, jobID, cursor, pipeline.DefaultMCPResponseMaxBytes, pipeline.DefaultMCPPageSize, baseURL)
	default:
		page, err = s.Pipeline.DeliverReceipt(ctx, sourceID, jobID, baseURL)
		if err == nil {
			s.mergeDeclaredReceiptFields(ctx, sourceID, jobID, &page)
		}
	}
	if err == nil {
		// Parent ExecutionResponse already carries top-level source_id and job_id.
		page.SourceID = ""
		page.JobID = 0
	}
	return page, err
}

func (s *Service) countIntactCachedRows(ctx context.Context, sourceID string) int64 {
	if strings.TrimSpace(sourceID) == "" {
		return 0
	}
	var cnt int64
	_ = s.DB.WithContext(ctx).Model(&pipeline.SourceRecord{}).
		Where("source_id = ? AND is_current = ?", sourceID, true).Count(&cnt).Error
	return cnt
}

func (s *Service) intactStateResponse(ctx context.Context, sourceID, status, errMsg string) ExecutionResponse {
	res := ExecutionResponse{
		SourceID: sourceID,
		Status:   status,
		Terminal: true,
		Error:    errMsg,
	}
	if strings.TrimSpace(sourceID) == "" {
		return res
	}
	var conn Connector
	if err := s.DB.WithContext(ctx).Select("active_version, executor").First(&conn, "source_id = ?", sourceID).Error; err == nil {
		res.ActiveVersion = conn.ActiveVersion
		res.Executor = conn.Executor
		res.IntactCachedRows = s.countIntactCachedRows(ctx, sourceID)
	}
	return res
}

func (s *Service) BuildJobResponse(ctx context.Context, taskID uint64, cursor, baseURL string) (ExecutionResponse, error) {
	return s.BuildJobResponseWithDelivery(ctx, taskID, cursor, baseURL, nil, nil, true)
}

func (s *Service) BuildJobResponseWithDelivery(ctx context.Context, taskID uint64, cursor, baseURL string, query *pipeline.RecordQuery, queries map[string]*pipeline.RecordQuery, rawPage bool) (ExecutionResponse, error) {
	var t taskmodel.CrawlTask
	if err := s.DB.WithContext(ctx).First(&t, taskID).Error; err != nil {
		return ExecutionResponse{}, err
	}
	if err := s.authorizeJobVersion(ctx, t); err != nil {
		return ExecutionResponse{}, err
	}
	out := ExecutionResponse{
		JobID:        t.ID,
		SourceID:     t.SourceID,
		Version:      t.ConnectorVersion,
		Executor:     t.Executor,
		Status:       string(t.Status),
		HitType:      t.HitType,
		Terminal:     t.Status.IsTerminal(),
		LatencyMS:    t.LatencyMS,
		RecordsSaved: t.RecordsSaved,
		Error:        t.LastError,
	}
	if t.Status == taskmodel.StatusSucceeded {
		page, err := s.deliverStoredView(ctx, t.SourceID, t.ID, cursor, baseURL, query, queries, rawPage)
		if err != nil {
			return out, err
		}
		out.Data = &page
	} else if (t.Status == taskmodel.StatusFailed || t.Status == taskmodel.StatusCancelled) && s.AuthorizeSource(ctx, t.SourceID) == nil {
		var conn Connector
		if err := s.DB.WithContext(ctx).Select("active_version").First(&conn, "source_id = ?", t.SourceID).Error; err == nil {
			out.ActiveVersion = conn.ActiveVersion
		}
		out.IntactCachedRows = s.countIntactCachedRows(ctx, t.SourceID)
	}
	if t.FailureCode == "silent_drift" {
		var drift DriftEvent
		if err := s.DB.WithContext(ctx).Order("id DESC").First(&drift, "job_id = ?", t.ID).Error; err == nil {
			out.Drift = &pipeline.DriftDiagnosis{Code: drift.Code, Reason: drift.Reason}
		}
	}
	return out, nil
}

func (s *Service) CancelJob(ctx context.Context, jobID uint64) (ExecutionResponse, error) {
	if err := s.AuthorizeJob(ctx, jobID); err != nil {
		return ExecutionResponse{}, err
	}
	row, err := repository.CancelCrawlTask(ctx, s.DB, jobID)
	if err != nil {
		return ExecutionResponse{}, err
	}
	worker.CancelActiveTask(jobID)
	return ExecutionResponse{
		JobID:    row.ID,
		SourceID: row.SourceID,
		Version:  row.ConnectorVersion,
		Status:   string(row.Status),
		Terminal: row.Status.IsTerminal(),
	}, nil
}

// ExecuteConnectorTask is the unified Worker entry point for both http_api and lua_sandbox connectors.
func (s *Service) ExecuteConnectorTask(ctx context.Context, t taskmodel.CrawlTask) (repository.PersistTaskResult, error) {
	if t.SourceID == "" || t.ConnectorVersion <= 0 {
		return nil, fmt.Errorf("crawl task %d missing source_id or connector_version", t.ID)
	}
	if t.TraceID != "" {
		ctx = contract.WithTraceID(ctx, t.TraceID)
	}
	started := time.Now()
	var ver ConnectorVersion
	if err := s.DB.WithContext(ctx).First(&ver, "source_id = ? AND version = ?", t.SourceID, t.ConnectorVersion).Error; err != nil {
		return nil, fmt.Errorf("load connector %s v%d: %w", t.SourceID, t.ConnectorVersion, err)
	}
	_, outSchema, err := contract.NormalizeOutputSchema([]byte(ver.OutputSchema))
	if err != nil {
		return nil, err
	}
	var params map[string]any
	if t.ParamsJSON != "" {
		_ = json.Unmarshal([]byte(t.ParamsJSON), &params)
	}

	var connMeta Connector
	var isTargetOverride bool
	if err := s.DB.WithContext(ctx).Select("url_pattern, kind").First(&connMeta, "source_id = ?", t.SourceID).Error; err == nil {
		if t.URL != "" && connMeta.URLPattern != "" && t.URL != connMeta.URLPattern {
			isTargetOverride = true
		}
	}
	allowLegalEmpty := (connMeta.Kind == KindDiscovery || len(params) > 0 || contract.HasDeclaredParameters([]byte(ver.InputSchema))) && outSchema.MinRows == 0 && !isTargetOverride

	var batchCount int
	var totalSaved int
	var lastBatchErr error
	var isPaginatedAPI bool
	cpHooks := &engine.CheckpointHooks{
		Get: func(ctx context.Context) (any, error) {
			var cur taskmodel.CrawlTask
			if err := s.DB.WithContext(ctx).Select("checkpoint_json").First(&cur, t.ID).Error; err != nil {
				return nil, err
			}
			if cur.CheckpointJSON == "" {
				return nil, nil
			}
			var val any
			dec := json.NewDecoder(strings.NewReader(cur.CheckpointJSON))
			dec.UseNumber()
			if err := dec.Decode(&val); err != nil {
				return nil, err
			}
			return val, nil
		},
		Save: func(ctx context.Context, cursor any, records []map[string]any, evidence []acquisition.Response) error {
			batchCount++
			var cpStr string
			if cursor != nil {
				if raw, mErr := json.Marshal(cursor); mErr == nil {
					cpStr = string(raw)
				}
			}
			skipMinRows := isPaginatedAPI || cursor != nil || (ver.PrimaryResponse && (t.CheckpointJSON != "" || batchCount > 1))
			requireNonEmpty := !allowLegalEmpty && t.RecordsSaved == 0 && batchCount == 1 && cursor == nil
			if ver.Executor == ExecutorLuaSandbox {
				normalizeLuaProvenance(records, evidence, t.URL, ver.PrimaryResponse)
			}
			saveErr := s.commitBatchCAS(ctx, t, ver, outSchema, cpStr, records, evidence, requireNonEmpty, allowLegalEmpty, !isTargetOverride, skipMinRows, &totalSaved)
			if saveErr != nil {
				lastBatchErr = saveErr
			}
			return saveErr
		},
	}

	var finalEvidence []acquisition.Response
	var finalRows []map[string]any
	var jobRows int64
	switch ver.Executor {
	case ExecutorHTTPAPI:
		var spec APISpec
		if err := json.Unmarshal([]byte(ver.SpecOrCode), &spec); err != nil {
			return nil, err
		}
		if isTargetOverride {
			spec.URLTemplate = t.URL
			if !strings.Contains(t.URL, "{") {
				spec.Pagination = "none"
				spec.MaxPages = 1
			}
		} else if spec.Pagination != "" && !strings.EqualFold(spec.Pagination, "none") && spec.MaxPages != 1 {
			isPaginatedAPI = true
		}
		finalRows, finalEvidence, err = ExecuteHTTPAPI(ctx, s.SafeClient, spec, withOptionalSchemaDefaults(ver.InputSchema, params), ver.AuthProfileRef, 0, cpHooks)
		if err != nil {
			if lastBatchErr != nil && (errors.Is(lastBatchErr, pipeline.ErrSilentDrift) || errors.Is(lastBatchErr, repository.ErrTaskTransitionConflict)) {
				return nil, fmt.Errorf("%w: %v", lastBatchErr, err)
			}
			return nil, err
		}
		if batchCount == 0 && (len(finalRows) > 0 || t.RecordsSaved == 0) {
			if cerr := s.commitBatchCAS(ctx, t, ver, outSchema, "", finalRows, finalEvidence, !allowLegalEmpty, allowLegalEmpty, !isTargetOverride, false, &totalSaved); cerr != nil {
				return nil, cerr
			}
		}
		if isPaginatedAPI && outSchema.MinRows > 0 {
			totalJobRows := t.RecordsSaved + len(finalRows)
			if totalJobRows < outSchema.MinRows {
				drift := &pipeline.DriftDiagnosis{
					Code:      "ROW_COUNT_BELOW_BASELINE",
					Reason:    fmt.Sprintf("yielded %d rows across pages, below expected min_rows %d", totalJobRows, outSchema.MinRows),
					TotalRows: totalJobRows,
				}
				if len(finalRows) > 0 {
					drift.SampleRow = finalRows[0]
				}
				if !isTargetOverride {
					_ = s.recordDriftFailure(ctx, t, ver, compactDriftSample(drift))
				}
				return nil, fmt.Errorf("%w: %s", pipeline.ErrSilentDrift, drift.Reason)
			}
		}
	case ExecutorLuaSandbox:
		finalRows, finalEvidence, err = s.runSandboxedLua(ctx, t, ver, params, cpHooks)
		if err != nil {
			if lastBatchErr != nil && (errors.Is(lastBatchErr, pipeline.ErrSilentDrift) || errors.Is(lastBatchErr, repository.ErrTaskTransitionConflict)) {
				return nil, fmt.Errorf("%w: %v", lastBatchErr, err)
			}
			return nil, err
		}
		if batchCount == 0 && (len(finalRows) > 0 || t.RecordsSaved == 0) {
			if cerr := s.commitBatchCAS(ctx, t, ver, outSchema, "", finalRows, finalEvidence, !allowLegalEmpty, allowLegalEmpty, !isTargetOverride, false, &totalSaved); cerr != nil {
				return nil, cerr
			}
		}
		if ver.PrimaryResponse {
			if err := s.DB.WithContext(ctx).Model(&pipeline.JobRecordHit{}).Where("job_id = ?", t.ID).Count(&jobRows).Error; err != nil {
				return nil, err
			}
			if jobRows < int64(outSchema.MinRows) {
				drift := &pipeline.DriftDiagnosis{
					Code: "ROW_COUNT_BELOW_BASELINE", Reason: fmt.Sprintf("yielded %d rows across pages, below expected min_rows %d", jobRows, outSchema.MinRows), TotalRows: int(jobRows),
				}
				if !isTargetOverride {
					_ = s.recordDriftFailure(ctx, t, ver, drift)
				}
				return nil, fmt.Errorf("%w: %s", pipeline.ErrSilentDrift, drift.Reason)
			}
		}
	default:
		return nil, fmt.Errorf("unknown executor %q", ver.Executor)
	}

	latencyMS := time.Since(started).Milliseconds()
	_ = finalRows
	return func(tx *gorm.DB) error {
		txCtx := tx.Statement.Context
		if txCtx == nil {
			txCtx = context.Background()
		}
		if err := s.Pipeline.PromoteJobToCurrentTx(txCtx, tx, t.SourceID, t.ID); err != nil {
			return err
		}
		now := time.Now().UTC()
		jobUpdates := map[string]any{
			"latency_ms":   latencyMS,
			"hits_tracked": true,
		}
		if ver.PrimaryResponse {
			jobUpdates["records_saved"] = jobRows
		}
		if err := tx.Model(&taskmodel.CrawlTask{}).Where("id = ?", t.ID).Updates(jobUpdates).Error; err != nil {
			return err
		}
		connUpdates := map[string]any{
			"reuse_count":          gorm.Expr("reuse_count + 1"),
			"consecutive_failures": 0,
			"last_verified_at":     now,
			"last_used_at":         now,
		}
		if !isTargetOverride {
			if storedParams := sanitizeStorableParamsJSON(params); storedParams != "" {
				connUpdates["last_params_json"] = storedParams
			}
		}
		if err := tx.Model(&Connector{}).Where("source_id = ? AND active_version = ?", t.SourceID, t.ConnectorVersion).Updates(connUpdates).Error; err != nil {
			return err
		}
		return tx.Create(&ExecutionMetric{
			SourceID:  t.SourceID,
			JobID:     t.ID,
			HitType:   chooseNonEmpty(t.HitType, t.Executor),
			Executor:  ver.Executor,
			LatencyMS: latencyMS,
			SavedRows: totalSaved,
		}).Error
	}, nil
}

func (s *Service) commitBatchCAS(
	ctx context.Context,
	t taskmodel.CrawlTask,
	ver ConnectorVersion,
	schema contract.OutputSchema,
	cpJSON string,
	records []map[string]any,
	evidence []acquisition.Response,
	requireNonEmpty bool,
	allowEmpty bool,
	allowDegrade bool,
	skipMinRows bool,
	totalSaved *int,
) error {
	var detectedDrift *pipeline.DriftDiagnosis
	var stagedCaptures []pipeline.StagedCapture
	if ver.UseCaptureEvents {
		var stageErr error
		stagedCaptures, stageErr = s.Pipeline.StageCaptureEvidence(ctx, fetchgov.CanonicalAuthProfileID(ver.AuthProfileRef), t.URL, evidence)
		if stageErr != nil {
			return stageErr
		}
	}
	var redundantBlobKeys []string
	err := s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var cur taskmodel.CrawlTask
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&cur, t.ID).Error; err != nil {
			return err
		}
		if cur.Status != taskmodel.StatusRunning || cur.RunToken != t.RunToken || cur.Cancelled {
			return repository.ErrTaskTransitionConflict
		}
		ingestRes, err := s.Pipeline.IngestBatchTx(ctx, tx, pipeline.IngestInput{
			SourceID:         t.SourceID,
			ConnectorVersion: ver.Version,
			JobID:            t.ID,
			OutputSchema:     schema,
			Records:          records,
			Evidence:         evidence,
			AllowEmptyBatch:  allowEmpty || !requireNonEmpty,
			RequireNonEmpty:  requireNonEmpty,
			SkipMinRows:      skipMinRows,
			StageOnly:        true,
			TargetURL:        t.URL,
			AuthProfileID:    fetchgov.CanonicalAuthProfileID(ver.AuthProfileRef),
			UseCaptureEvents: ver.UseCaptureEvents,
			StagedCaptures:   stagedCaptures,
		})
		if err != nil {
			if errors.Is(err, pipeline.ErrSilentDrift) && ingestRes.Drift != nil {
				detectedDrift = ingestRes.Drift
			}
			return err
		}
		redundantBlobKeys = append(redundantBlobKeys, ingestRes.RedundantBlobKeys...)
		changed := effectiveJobRows(ingestRes)
		*totalSaved += changed
		return repository.UpdateCrawlTaskCheckpointCAS(ctx, tx, t.ID, t.RunToken, cpJSON, changed)
	})
	if err != nil {
		s.Pipeline.CleanupStagedCaptures(ctx, stagedCaptures)
	} else {
		s.Pipeline.RemoveRedundantBlobKeys(ctx, redundantBlobKeys)
	}
	if err != nil && detectedDrift != nil && allowDegrade {
		// Record drift diagnosis and degraded connector status in a SEPARATE
		// committed transaction after the ingestion transaction rolls back,
		// ensuring prior good records remain untouched while drift metadata persists.
		if derr := s.recordDriftFailure(ctx, t, ver, detectedDrift); derr != nil && !errors.Is(derr, repository.ErrTaskTransitionConflict) {
			return fmt.Errorf("%w (record drift failed: %v)", err, derr)
		}
	}
	return err
}

func (s *Service) recordDriftFailure(ctx context.Context, t taskmodel.CrawlTask, ver ConnectorVersion, drift *pipeline.DriftDiagnosis) error {
	if drift == nil {
		return nil
	}
	sampleJSON, _ := json.Marshal(drift.SampleRow)
	return s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var cur taskmodel.CrawlTask
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&cur, t.ID).Error; err != nil {
			return err
		}
		if cur.Status != taskmodel.StatusRunning || cur.RunToken != t.RunToken || cur.Cancelled {
			return repository.ErrTaskTransitionConflict
		}
		if err := tx.Create(&DriftEvent{
			SourceID:         t.SourceID,
			ConnectorVersion: ver.Version,
			JobID:            t.ID,
			Code:             drift.Code,
			Reason:           drift.Reason,
			SampleJSON:       string(sampleJSON),
		}).Error; err != nil {
			return err
		}
		if err := tx.Model(&Connector{}).
			Where("source_id = ? AND active_version = ?", t.SourceID, ver.Version).
			Updates(map[string]any{
				"status":               StatusDegraded,
				"consecutive_failures": gorm.Expr("consecutive_failures + 1"),
				"last_drift_reason":    drift.Reason,
			}).Error; err != nil {
			return err
		}
		return tx.Create(&ExecutionMetric{
			SourceID:      t.SourceID,
			JobID:         t.ID,
			HitType:       chooseNonEmpty(t.HitType, ver.Executor),
			Executor:      ver.Executor,
			DriftDetected: true,
		}).Error
	})
}

type trialOutcome struct {
	Rows       []map[string]any
	Evidence   []acquisition.Response
	NextCursor any
	LatencyMS  int64
	Drift      *pipeline.DriftDiagnosis
}

func compactDriftSample(drift *pipeline.DriftDiagnosis) *pipeline.DriftDiagnosis {
	if drift == nil || len(drift.SampleRow) == 0 {
		return drift
	}
	cp := *drift
	sample := make(map[string]any, len(drift.SampleRow))
	for k, v := range drift.SampleRow {
		if s, ok := v.(string); ok {
			runes := []rune(s)
			if len(runes) > pipeline.DefaultReceiptFieldChars {
				sample[k] = string(runes[:pipeline.DefaultReceiptFieldChars]) + "..."
				continue
			}
		}
		sample[k] = v
	}
	cp.SampleRow = sample
	return &cp
}

func (s *Service) validateAPITrial(ctx context.Context, spec APISpec, params map[string]any, authProfile string, schema contract.OutputSchema, allowEmpty bool, targetURL string, seed *acquisition.Response) (trialOutcome, error) {
	started := time.Now()
	var nextCursor any
	cp := &engine.CheckpointHooks{
		Save: func(_ context.Context, cursor any, _ []map[string]any, _ []acquisition.Response) error {
			nextCursor = cursor
			return nil
		},
	}
	fetchWithProbeCache := func(fctx context.Context, req fetchgov.FetchRequest) (acquisition.Response, error) {
		if (req.Method == "" || strings.EqualFold(req.Method, http.MethodGet)) && len(req.Headers) == 0 && req.Body == "" && s.Prober != nil {
			if seed != nil && req.URL == targetURL {
				cached := *seed
				cached.Receipt.ReusedSnapshot = true
				return cached, nil
			}
			if cached, ok := s.Prober.LookupRecent(req.URL, req.AuthProfile); seed == nil && ok {
				cached.Receipt.ReusedSnapshot = true
				return cached, nil
			}
		}
		return s.SafeClient.Fetch(fctx, req)
	}
	rows, evidence, err := executeHTTPAPIWithFetch(ctx, s.SafeClient, spec, params, authProfile, 1, cp, fetchWithProbeCache)
	if err != nil {
		return trialOutcome{}, err
	}
	if spec.MaxPages == 1 {
		nextCursor = nil
	}
	if st, ok := nextCursor.(apiCursorState); ok && st.Done {
		nextCursor = nil
	}
	trialSchema := schema
	if nextCursor != nil && trialSchema.MinRows > 1 {
		// Multi-page trial validates page 1 schema & non-empty yield without double-fetching;
		// full min_rows is enforced once all remaining pages complete in ExecuteConnectorTask.
		trialSchema.MinRows = 1
	}
	if drift := pipeline.CheckSilentDrift(rows, trialSchema, evidence, allowEmpty); drift != nil {
		return trialOutcome{Drift: compactDriftSample(drift), Evidence: evidence}, fmt.Errorf("%s: %s", drift.Code, drift.Reason)
	}
	return trialOutcome{
		Rows:       rows,
		Evidence:   evidence,
		NextCursor: nextCursor,
		LatencyMS:  time.Since(started).Milliseconds(),
	}, nil
}

func (s *Service) validateLuaTrial(ctx context.Context, targetURL, code string, params map[string]any, authProfile string, schema contract.OutputSchema, allowEmpty bool, seed *acquisition.Response, primary bool) (trialOutcome, error) {
	started := time.Now()
	var seedSnaps map[string]acquisition.Response
	if seed == nil && s.Prober != nil && !primary {
		if cached, ok := s.Prober.LookupRecent(targetURL, authProfile); ok {
			seed = &cached
		}
	}
	if seed != nil && seed.Receipt.SnapshotKey != "" {
		cached := *seed
		if primary {
			cached = forLuaResponse(cached)
		}
		cached.Receipt.ReusedSnapshot = true
		seedSnaps = map[string]acquisition.Response{cached.Receipt.SnapshotKey: cached}
	}
	luaTimeout := 20 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem > 0 {
			if rem > 30*time.Second {
				rem = 30 * time.Second
			}
			luaTimeout = rem
		}
	}
	req := programrunner.Request{
		Program: engine.ProgramRequest{
			Code:              code,
			TargetURL:         targetURL,
			Params:            params,
			AllowPartialItems: false,
		},
		Limits: engine.ProgramLimits{
			Timeout:        luaTimeout,
			MaxRequests:    10,
			MaxBytes:       int64(fetchgov.DefaultMaxBodyBytes),
			MaxItems:       200,
			MaxOutputBytes: 2 * 1024 * 1024,
		},
		AuthProfile:   authProfile,
		RespectRobots: s.Cfg.RespectRobots,
		Snapshots:     seedSnaps,
	}
	if primary {
		if seed == nil {
			fetched, err := s.fetchPrimaryLuaResponse(ctx, targetURL, authProfile)
			if err != nil {
				return trialOutcome{}, err
			}
			seed = &fetched
		}
		saved := forLuaResponse(*seed)
		req.Program.SavedResponse = &saved
		req.Program.StopAfterCheckpoint = true
	}
	var result engine.ProgramResult
	var err error
	if s.Cfg.ExecuteLua != nil {
		result, err = s.Cfg.ExecuteLua(ctx, req, nil)
	} else if s.Runner != nil {
		runCtx := ctx
		if len(seedSnaps) > 0 {
			if sharedCtx, cleanup, sErr := s.Runner.ShareSnapshots(ctx, seedSnaps); sErr == nil && cleanup != nil {
				defer cleanup()
				runCtx = sharedCtx
			}
		}
		result, err = s.Runner.Execute(runCtx, req)
	} else {
		var resp programrunner.Response
		resp, err = programrunner.RunWithClient(ctx, req, nil, nil, s.SafeClient)
		if resp.Result != nil {
			result = *resp.Result
		}
	}
	if err != nil {
		evidence := result.SourceEvidence
		if len(evidence) == 0 && seed != nil {
			evidence = []acquisition.Response{*seed}
		}
		return trialOutcome{Evidence: evidence}, err
	}
	rows := extractItemsSlice(result.Collection)
	if len(rows) == 0 && len(result.CheckpointedItems) > 0 {
		rows = result.CheckpointedItems
	}
	normalizeLuaProvenance(rows, result.SourceEvidence, targetURL, primary)
	trialSchema := schema
	if primary && result.FinalCheckpoint != nil && trialSchema.MinRows > 1 {
		trialSchema.MinRows = 1
	}
	if drift := pipeline.CheckSilentDrift(rows, trialSchema, result.SourceEvidence, allowEmpty); drift != nil {
		return trialOutcome{Drift: compactDriftSample(drift), Evidence: result.SourceEvidence}, fmt.Errorf("%s: %s", drift.Code, drift.Reason)
	}
	return trialOutcome{
		Rows:       rows,
		Evidence:   result.SourceEvidence,
		NextCursor: result.FinalCheckpoint,
		LatencyMS:  time.Since(started).Milliseconds(),
	}, nil
}

func (s *Service) runSandboxedLua(ctx context.Context, t taskmodel.CrawlTask, ver ConnectorVersion, params map[string]any, cp *engine.CheckpointHooks) ([]map[string]any, []acquisition.Response, error) {
	req := programrunner.Request{
		Program: engine.ProgramRequest{
			Code:      ver.SpecOrCode,
			TargetURL: t.URL,
			Params:    params,
		},
		Limits:        s.luaLimits,
		AuthProfile:   ver.AuthProfileRef,
		RespectRobots: s.Cfg.RespectRobots,
		HasCheckpoint: cp != nil,
	}
	if ver.PrimaryResponse && t.CheckpointJSON == "" {
		primary, err := s.fetchPrimaryLuaResponse(ctx, t.URL, ver.AuthProfileRef)
		if err != nil {
			return nil, nil, err
		}
		req.Program.SavedResponse = &primary
		if primary.Receipt.SnapshotKey != "" {
			req.Snapshots = map[string]acquisition.Response{primary.Receipt.SnapshotKey: primary}
		}
	}
	var result engine.ProgramResult
	var err error
	if s.Cfg.ExecuteLua != nil {
		result, err = s.Cfg.ExecuteLua(ctx, req, cp)
	} else if s.Runner != nil {
		if s.Cfg.CheckpointBaseURL != "" && cp != nil {
			cbToken := contract.RandomToken()
			unregister := s.Hub.Register(strconv.FormatUint(t.ID, 10), cbToken, cp)
			defer unregister()
			req.CheckpointCallbackURL = strings.TrimRight(s.Cfg.CheckpointBaseURL, "/") + "/internal/checkpoints/" + strconv.FormatUint(t.ID, 10)
			req.CheckpointCallbackToken = cbToken
		}
		result, err = s.Runner.Execute(ctx, req)
	} else {
		var resp programrunner.Response
		resp, err = programrunner.RunWithClient(ctx, req, nil, cp, s.SafeClient)
		if resp.Result != nil {
			result = *resp.Result
		}
	}
	if err != nil {
		return nil, result.SourceEvidence, err
	}
	rows := extractItemsSlice(result.Collection)
	normalizeLuaProvenance(rows, result.SourceEvidence, t.URL, ver.PrimaryResponse)
	return rows, result.SourceEvidence, nil
}

// normalizeLuaProvenance binds rows produced by a lua_sandbox script to the
// script's fetched response URL when a pre-fetched primary response (SavedResponse)
// was unused and the script itself fetched exactly one distinct 2xx endpoint.
// Multi-endpoint scripts that omit _evidence_url remain unmatched rather than guessing.
func normalizeLuaProvenance(rows []map[string]any, evidence []acquisition.Response, primaryURL string, primary bool) {
	if len(rows) == 0 || len(evidence) <= 1 {
		return
	}
	urlSet := make(map[string]bool, len(evidence)*2)
	scriptURLs := make(map[string]bool)
	var singleScriptURL string
	startIdx := 0
	if primary {
		startIdx = 1
	}
	for i, ev := range evidence {
		if ev.Body == "" {
			continue
		}
		for _, u := range []string{ev.Receipt.URL, ev.Receipt.RequestedURL} {
			u = strings.TrimSpace(u)
			if u == "" {
				continue
			}
			urlSet[u] = true
			urlSet[strings.TrimRight(u, "/")] = true
		}
		if i >= startIdx && ev.Receipt.Status >= 200 && ev.Receipt.Status < 300 {
			cand := strings.TrimSpace(ev.Receipt.URL)
			if cand == "" {
				cand = strings.TrimSpace(ev.Receipt.RequestedURL)
			}
			if cand != "" {
				norm := strings.TrimRight(cand, "/")
				if !scriptURLs[norm] {
					scriptURLs[norm] = true
					singleScriptURL = cand
				}
			}
		}
	}
	if len(scriptURLs) != 1 || singleScriptURL == "" {
		return
	}
	primaryTrim := strings.TrimRight(strings.TrimSpace(primaryURL), "/")
	for _, row := range rows {
		if ev, ok := row["_evidence_url"].(string); ok && strings.TrimSpace(ev) != "" {
			continue
		}
		if src, ok := row["source_url"].(string); ok {
			trimmed := strings.TrimRight(strings.TrimSpace(src), "/")
			if trimmed != "" && (urlSet[trimmed] || (primaryTrim != "" && trimmed == primaryTrim)) {
				continue
			}
		}
		row["_evidence_url"] = singleScriptURL
	}
}

func (s *Service) fetchPrimaryLuaResponse(ctx context.Context, targetURL, profile string) (acquisition.Response, error) {
	resp, err := s.SafeClient.Fetch(ctx, fetchgov.FetchRequest{URL: targetURL, AuthProfile: profile, Stateless: true})
	if err != nil {
		return acquisition.Response{}, err
	}
	if resp.Receipt.Status < 200 || resp.Receipt.Status >= 300 {
		return acquisition.Response{}, fmt.Errorf("source HTTP status %d", resp.Receipt.Status)
	}
	return forLuaResponse(resp), nil
}

func forLuaResponse(resp acquisition.Response) acquisition.Response {
	resp.Receipt.Headers = resp.Receipt.DiagnosticHeaders()
	resp.Receipt.Cookies = nil
	resp.Receipt.SetCookieNames = nil
	return resp
}

// StartHotCanaryMonitor periodically checks recently used active connectors without probing stale ones.
func (s *Service) StartHotCanaryMonitor(ctx context.Context, interval, maxInactive time.Duration, staleAfter time.Duration) {
	if interval <= 0 {
		interval = 15 * time.Minute
	}
	if maxInactive <= 0 {
		maxInactive = 14 * 24 * time.Hour
	}
	if staleAfter <= 0 {
		staleAfter = 6 * time.Hour
	}
	s.canaryMu.Lock()
	if s.canaryStop != nil {
		s.canaryMu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.canaryStop = cancel
	s.canaryMu.Unlock()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				_ = s.ProbeHotConnectorsOnce(runCtx, maxInactive, staleAfter)
			}
		}
	}()
}

func canaryBatchSize() int {
	if raw := strings.TrimSpace(os.Getenv("GORELAY_CANARY_BATCH_SIZE")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > 500 {
				return 500
			}
			return n
		}
	}
	return 50
}

func isSensitiveParamKey(key string) bool {
	lk := strings.ToLower(strings.TrimSpace(key))
	for _, kw := range []string{"password", "passwd", "secret", "token", "auth", "cookie", "credential", "api_key", "apikey"} {
		if strings.Contains(lk, kw) {
			return true
		}
	}
	return false
}

func sanitizeStorableParamsJSON(params map[string]any) string {
	if len(params) == 0 {
		return ""
	}
	clean := make(map[string]any, len(params))
	for k, v := range params {
		if isSensitiveParamKey(k) {
			continue
		}
		clean[k] = v
	}
	if len(clean) == 0 {
		return ""
	}
	raw, err := json.Marshal(clean)
	if err != nil {
		return ""
	}
	return string(raw)
}

func (s *Service) ProbeHotConnectorsOnce(ctx context.Context, maxInactive, staleAfter time.Duration) error {
	now := time.Now().UTC()
	activeCutoff := now.Add(-maxInactive)
	verifyCutoff := now.Add(-staleAfter)
	var hot []Connector
	if err := s.DB.WithContext(ctx).
		Where("status = ? AND last_used_at >= ? AND (last_verified_at IS NULL OR last_verified_at < ?)", StatusActive, activeCutoff, verifyCutoff).
		Order("CASE WHEN last_verified_at IS NULL THEN 0 ELSE 1 END ASC, last_verified_at ASC, source_id ASC").
		Limit(canaryBatchSize()).
		Find(&hot).Error; err != nil {
		return err
	}
	for _, c := range hot {
		checkedAt := time.Now().UTC()
		var params map[string]any
		if strings.TrimSpace(c.LastParamsJSON) != "" {
			_ = json.Unmarshal([]byte(c.LastParamsJSON), &params)
		}
		if params == nil {
			params = map[string]any{}
		}
		ver, verErr := s.getVersionInput(ctx, c.SourceID, c.ActiveVersion)
		if verErr != nil {
			_ = s.DB.WithContext(ctx).Create(&CanaryCheckRun{
				SourceID:   c.SourceID,
				Status:     CanaryStatusFailed,
				ParamsJSON: c.LastParamsJSON,
				Error:      verErr.Error(),
				CheckedAt:  checkedAt,
			}).Error
			continue
		}
		if valErr := contract.ValidateParameters(ver.schema, params); valErr != nil {
			_ = s.DB.WithContext(ctx).Create(&CanaryCheckRun{
				SourceID:   c.SourceID,
				Status:     CanaryStatusSkippedMissingParams,
				ParamsJSON: c.LastParamsJSON,
				Error:      valErr.Error(),
				CheckedAt:  checkedAt,
			}).Error
			continue
		}
		res, runErr := s.RunConnector(ctx, RunConnectorInput{
			SourceID:     c.SourceID,
			Params:       params,
			ForceRefresh: true,
			WaitMS:       0,
		}, "")
		runRow := CanaryCheckRun{
			SourceID:   c.SourceID,
			ParamsJSON: c.LastParamsJSON,
			CheckedAt:  checkedAt,
		}
		if runErr != nil {
			runRow.Status = CanaryStatusFailed
			runRow.Error = runErr.Error()
		} else {
			runRow.Status = CanaryStatusTriggered
			runRow.JobID = res.JobID
		}
		_ = s.DB.WithContext(ctx).Create(&runRow).Error
	}
	return nil
}

func (s *Service) ListCanaryRuns(ctx context.Context, sourceID string, limit int) ([]CanaryCheckRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := s.DB.WithContext(ctx).Model(&CanaryCheckRun{})
	if sid := strings.TrimSpace(sourceID); sid != "" {
		q = q.Where("source_id = ?", sid)
	}
	var runs []CanaryCheckRun
	if err := q.Order("id DESC").Limit(limit).Find(&runs).Error; err != nil {
		return nil, err
	}
	return runs, nil
}

func extractItemsSlice(collection map[string]any) []map[string]any {
	if collection == nil {
		return nil
	}
	raw, ok := collection["items"]
	if !ok {
		return nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	rows := make([]map[string]any, 0, len(arr))
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			rows = append(rows, m)
		}
	}
	return rows
}

func chooseNonEmpty(preferred, fallback string) string {
	if strings.TrimSpace(preferred) != "" {
		return preferred
	}
	return fallback
}

// withOptionalSchemaDefaults supplies empty string values during template
// expansion for parameters explicitly declared as optional in input_schema,
// while leaving undeclared or required missing placeholders unresolved to fail fast.
func withOptionalSchemaDefaults(inputSchemaJSON string, params map[string]any) map[string]any {
	if strings.TrimSpace(inputSchemaJSON) == "" {
		return params
	}
	var schema struct {
		Properties map[string]any `json:"properties"`
		Required   []string       `json:"required"`
	}
	if err := json.Unmarshal([]byte(inputSchemaJSON), &schema); err != nil || len(schema.Properties) == 0 {
		return params
	}
	reqSet := make(map[string]bool, len(schema.Required))
	for _, r := range schema.Required {
		reqSet[r] = true
	}
	var out map[string]any
	for name := range schema.Properties {
		if reqSet[name] {
			continue
		}
		if _, exists := params[name]; exists {
			continue
		}
		if out == nil {
			out = make(map[string]any, len(params)+len(schema.Properties))
			for k, v := range params {
				out[k] = v
			}
		}
		out[name] = ""
	}
	if out == nil {
		return params
	}
	return out
}
