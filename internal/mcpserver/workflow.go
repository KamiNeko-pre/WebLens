package mcpserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorelay/internal/connector"
	"gorelay/internal/contract"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/probe"
	taskmodel "gorelay/internal/task"
)

type ProbeInput struct {
	URL         string `json:"url" jsonschema:"Public HTTP(S) URL to inspect."`
	DetectAPI   *bool  `json:"detect_api,omitempty" jsonschema:"Sniff JSON endpoints and embedded JSON in HTML (defaults to true). Pass false to skip browser API sniffing."`
	UseBrowser  string `json:"use_browser,omitempty" jsonschema:"Headless browser policy: auto (default), always, or never."`
	AuthProfile string `json:"auth_profile,omitempty" jsonschema:"Optional configured auth_profile name for this domain."`
	LinkQuery   string `json:"link_query,omitempty" jsonschema:"Literal filter for discovered same-site links by URL or anchor text."`
}

type ProbeOutput struct {
	probe.ProbeResult
	TargetURL     string               `json:"target_url"`
	JSONSchema    map[string]string    `json:"json_schema,omitempty"`
	SampleRows    []map[string]any     `json:"sample_rows,omitempty"`
	EmbeddedJSON  []probe.CandidateAPI `json:"embedded_json,omitempty"`
	XHRCandidates []probe.CandidateAPI `json:"xhr_candidates,omitempty"`
}

func (b ConnectorBackend) Probe(ctx context.Context, in ProbeInput) (ProbeOutput, error) {
	urlStr := strings.TrimSpace(in.URL)
	if !strings.ContainsAny(urlStr, ":/ ?#") && strings.Contains(urlStr, ".") {
		urlStr = "https://" + urlStr
	}
	if len(in.LinkQuery) > 256 {
		return ProbeOutput{}, invalidArgs("link_query must fit 256 bytes")
	}
	isolated := b.Service.SafeClient.HasIsolatedBrowser()
	if in.UseBrowser == "always" && (!isolated || fetchgov.CanonicalAuthProfileID(in.AuthProfile) != "") {
		return ProbeOutput{}, invalidArgs("browser rendering requires the configured sidecar and anonymous access")
	}
	detectAPI := true
	if in.DetectAPI != nil {
		detectAPI = *in.DetectAPI
	}
	useBrowser := in.UseBrowser
	if !isolated {
		useBrowser = "never"
	}
	out, err := b.ProbeSource(ctx, ProbeSourceInput{
		URL:         urlStr,
		DetectAPI:   detectAPI,
		UseBrowser:  useBrowser,
		AuthProfile: in.AuthProfile,
		Reference:   true,
		LinkQuery:   in.LinkQuery,
	})
	result := ProbeOutput{ProbeResult: out, TargetURL: out.URL}
	if out.JSONSummary != nil {
		result.JSONSchema = out.JSONSummary.Fields
		if out.JSONSummary.SampleRow != nil {
			result.SampleRows = []map[string]any{out.JSONSummary.SampleRow}
		}
		metaOnly := *out.JSONSummary
		metaOnly.Fields = nil
		metaOnly.SampleRow = nil
		result.JSONSummary = &metaOnly
	}
	var remaining []probe.CandidateAPI
	for _, api := range out.CandidateAPIs {
		if strings.HasPrefix(api.Source, "embedded_json") {
			result.EmbeddedJSON = append(result.EmbeddedJSON, api)
		} else if api.Source == "xhr_network" {
			result.XHRCandidates = append(result.XHRCandidates, api)
		} else if api.Source == "direct_endpoint" && out.JSONSummary != nil {
			continue
		} else {
			remaining = append(remaining, api)
		}
	}
	// Deduplicate v3 response: keep categorized embedded_json and xhr_candidates
	// without repeating identical entries in candidate_apis and network_captures.
	result.CandidateAPIs = remaining
	result.NetworkCaptures = nil
	if err != nil {
		var tf *ToolFailure
		if errors.As(err, &tf) && len(tf.RecoverySteps) > 0 {
			for i, step := range tf.RecoverySteps {
				tf.RecoverySteps[i] = strings.ReplaceAll(step, "gorelay_probe_source", "gorelay_probe")
				tf.RecoverySteps[i] = strings.ReplaceAll(tf.RecoverySteps[i], "gorelay_deploy_and_run", "gorelay_deploy")
			}
		}
	}
	return result, err
}

type DeployInput struct {
	SourceID     string             `json:"source_id" jsonschema:"Unique connector ID, e.g. 'github_releases' or 'macro_indicators'."`
	Kind         string             `json:"kind,omitempty" jsonschema:"Connector kind: 'data' (fixed dataset) or 'discovery' (parameterized source finder for unknown targets; allows empty results). Defaults to data."`
	Executor     string             `json:"executor,omitempty" jsonschema:"Execution engine: 'http_api' or 'lua_sandbox' (auto-inferred from api_spec/lua_code if omitted)."`
	Description  string             `json:"description,omitempty" jsonschema:"Short human-readable description of what this connector collects."`
	TargetURL    string             `json:"target_url,omitempty" jsonschema:"Target URL for lua_sandbox (or concrete probed URL for probe_ref; optional when api_spec.url_template + params expands to the probed URL)."`
	ProbeRef     string             `json:"probe_ref,omitempty" jsonschema:"Short-lived probe_ref from gorelay_probe to reuse the probed response without re-fetching during dry-run validation."`
	APISpec      *APISpecInput      `json:"api_spec,omitempty" jsonschema:"Declarative JSON API spec for http_api (mutually exclusive with lua_code)."`
	LuaCode      string             `json:"lua_code,omitempty" jsonschema:"Sandboxed Lua script for lua_sandbox (mutually exclusive with api_spec). Uses TARGET_URL, PARAMS, http_request, html_select, feed_parse, checkpoint.get/save, and returns 'true, {items=records}'."`
	InputSchema  map[string]any     `json:"input_schema,omitempty" jsonschema:"Optional JSON Schema object declaring runtime params (e.g. {\"type\":\"object\",\"properties\":{\"owner\":{\"type\":\"string\"}},\"required\":[\"owner\"]})."`
	OutputSchema *OutputSchemaInput `json:"output_schema,omitempty" jsonschema:"Output schema defining extracted fields and entity_keys. Required unless rollback_to is set."`
	Params       map[string]any     `json:"params,omitempty" jsonschema:"Sample runtime parameters used to validate dry_run and initial publish."`
	AuthProfile  string             `json:"auth_profile,omitempty" jsonschema:"Optional configured auth_profile name for authenticated targets."`
	DryRun       *bool              `json:"dry_run,omitempty" jsonschema:"Defaults to true (validates without publishing). Pass false to commit the validated version."`
	WaitSeconds  *int               `json:"wait_seconds,omitempty" jsonschema:"Max wait time in seconds for initial run (default 8, max 60)."`
	RollbackTo   int                `json:"rollback_to,omitempty" jsonschema:"Positive version number to restore (requires dry_run=false)."`
}

func (b ConnectorBackend) Deploy(ctx context.Context, in DeployInput) (ExecutionOutput, error) {
	dryRun := in.DryRun == nil || *in.DryRun
	if in.APISpec != nil && in.LuaCode != "" {
		return ExecutionOutput{}, invalidArgs("provide api_spec or lua_code")
	}
	if in.RollbackTo < 0 || (in.RollbackTo > 0 && dryRun) {
		return ExecutionOutput{}, invalidArgs("rollback_to requires a positive version and dry_run=false")
	}
	if in.ProbeRef != "" && in.APISpec == nil && in.LuaCode == "" && in.RollbackTo == 0 &&
		(in.Executor == "" || in.Executor == connector.ExecutorHTTPAPI) {
		profile := fetchgov.CanonicalAuthProfileID(in.AuthProfile)
		if err := contract.AuthorizeProfile(ctx, profile); err != nil {
			return ExecutionOutput{}, err
		}
		target, draft, ok := b.Service.Prober.DraftForReference(in.ProbeRef, strings.TrimSpace(in.TargetURL), profile)
		if !ok {
			return ExecutionOutput{}, invalidArgs("provide an api_spec or lua_code, or a fresh probe_ref from a direct JSON API")
		}
		if draft.Pagination != "none" {
			return ExecutionOutput{}, invalidArgs("the probe found pagination hints; provide api_spec with the expected paging rules")
		}
		in.TargetURL = target
		in.APISpec = &APISpecInput{
			URLTemplate: draft.URLTemplate, Method: draft.Method, Headers: draft.Headers, BodyTemplate: draft.BodyTemplate,
			ItemsPath: draft.ItemsPath, FieldMapping: draft.FieldMapping, Pagination: draft.Pagination,
		}
	}
	wait, err := waitMilliseconds(in.WaitSeconds, 8, 60)
	if err != nil {
		return ExecutionOutput{}, err
	}
	out, err := b.DeployAndRun(ctx, DeployAndRunInput{
		SourceID: in.SourceID, Kind: in.Kind, Executor: in.Executor, Description: in.Description, TargetURL: in.TargetURL, SpecOrCode: in.LuaCode,
		APISpec: in.APISpec, InputSchema: in.InputSchema, OutputSchema: in.OutputSchema, Params: in.Params,
		AuthProfile: in.AuthProfile, DryRun: dryRun, UseTrial: true, ProbeRef: in.ProbeRef,
		WaitMS: wait, RollbackTo: in.RollbackTo,
	})
	if err != nil {
		var tf *ToolFailure
		// Only fill in the generic checklist when the failure did not already
		// carry code-specific guidance (e.g. deployRecovery for SILENT_EMPTY_RESULT).
		if errors.As(err, &tf) && len(tf.RecoverySteps) == 0 {
			tf.RecoverySteps = defaultRecovery["gorelay_deploy"]
		}
		return out, err
	}
	if !out.Terminal {
		out.Status = string(taskmodel.StatusRunning)
	}
	return out, nil
}

type StatusInput struct {
	Domain      string `json:"domain,omitempty" jsonschema:"Filter connectors by exact hostname, e.g. api.github.com."`
	Keyword     string `json:"keyword,omitempty" jsonschema:"Substring filter across source_id, description, and url_pattern."`
	Kind        string `json:"kind,omitempty" jsonschema:"Filter by connector kind: 'data' (fixed dataset) or 'discovery' (parameterized source finder)."`
	SourceID    string `json:"source_id,omitempty" jsonschema:"Inspect a specific connector by source_id."`
	JobID       uint64 `json:"job_id,omitempty" jsonschema:"Poll the status of a specific job_id."`
	Cursor      string `json:"cursor,omitempty" jsonschema:"Pagination cursor from a previous connector list response."`
	WaitSeconds *int   `json:"wait_seconds,omitempty" jsonschema:"Job poll wait from 0 to 15 seconds (only with job_id)."`
}

type StatusOutput struct {
	*connector.JobProgress
	*connector.ListSourcesPage
	AuthProfiles []fetchgov.AuthProfileInfo `json:"auth_profiles,omitempty"`
}

func (b ConnectorBackend) Status(ctx context.Context, in StatusInput) (StatusOutput, error) {
	wait, err := waitMilliseconds(in.WaitSeconds, 0, 15)
	if err != nil {
		return StatusOutput{}, err
	}
	if in.JobID != 0 {
		progress, err := b.Service.JobProgress(ctx, in.JobID, time.Duration(wait)*time.Millisecond)
		return StatusOutput{JobProgress: &progress}, err
	}
	page, err := b.Service.ListSources(ctx, connector.ListSourcesInput{
		SourceID: in.SourceID, Kind: in.Kind, Domain: in.Domain, Keyword: in.Keyword, Cursor: in.Cursor, FreshnessTTLSec: 3600,
	})
	return StatusOutput{ListSourcesPage: &page, AuthProfiles: b.Service.AuthorizedAuthProfiles(ctx)}, err
}

type RunSourceInput struct {
	SourceID          string                 `json:"source_id,omitempty" jsonschema:"Connector source_id to run or read from cache (mutually exclusive with job_id)."`
	JobID             uint64                 `json:"job_id,omitempty" jsonschema:"Existing succeeded job_id to filter, group, or export (mutually exclusive with source_id)."`
	Params            map[string]any         `json:"params,omitempty" jsonschema:"Runtime parameters when calling with source_id."`
	Filter            []FilterConditionInput `json:"filter,omitempty" jsonschema:"AND filters; supports eq, ne, gt, gte, lt, lte, contains, icontains, regex, exists, is_null."`
	Fields            []string               `json:"fields,omitempty" jsonschema:"Subset of output_schema fields (plus optional source_url) to project."`
	GroupBy           string                 `json:"group_by,omitempty" jsonschema:"Group-count field (defaults to descending count when order_by is omitted)."`
	GroupPrefix       int                    `json:"group_prefix,omitempty" jsonschema:"Optional character prefix length for group_by keys (e.g. 10 buckets ISO timestamps into YYYY-MM-DD)."`
	OrderBy           string                 `json:"order_by,omitempty" jsonschema:"Sort field; prefix '-' or append ' desc' for descending (e.g. '-published_at' or '-count' for group_by)."`
	Limit             int                    `json:"limit,omitempty" jsonschema:"Max rows or groups to return."`
	MaxFieldChars     int                    `json:"max_field_chars,omitempty" jsonschema:"Maximum characters per returned string. Defaults to 240; maximum 2048. Set this when a needed value is truncated."`
	Cursor            string                 `json:"cursor,omitempty" jsonschema:"Pagination cursor from next_cursor (valid only with the same job_id and view parameters)."`
	ExportFormat      string                 `json:"export_format,omitempty" jsonschema:"Output format: 'json' (default), 'markdown' (inline table), or 'csv' (returns signed download export_url + preview)."`
	IncludeProvenance bool                   `json:"include_provenance,omitempty" jsonschema:"When true on non-grouped views, includes _capture_ref and _source_url columns in CSV, JSON, and Markdown outputs."`
	WaitSeconds       *int                   `json:"wait_seconds,omitempty" jsonschema:"Defaults to 8; maximum 60."`
	Refresh           bool                   `json:"refresh,omitempty" jsonschema:"Bypass freshness cache and trigger a fresh fetch (only with source_id)."`
}

type RunSourceOutput struct {
	connector.JobProgress
	HitType      string           `json:"hit_type,omitempty"`
	Columns      []string         `json:"columns,omitempty"`
	RowCount     int              `json:"row_count"`
	TotalMatched int              `json:"total_matched,omitempty"`
	Records      []map[string]any `json:"records,omitempty"`
	Groups       []map[string]any `json:"groups,omitempty"`
	Preview      []map[string]any `json:"preview,omitempty"`
	Markdown     string           `json:"markdown,omitempty"`
	ExportURL    string           `json:"export_url,omitempty" jsonschema:"Time-limited signed CSV download link for direct browser download (do not pass to gorelay_fetch)."`
	NextCursor   string           `json:"next_cursor,omitempty"`
	CaptureRefs  []string         `json:"capture_refs,omitempty"`
}

func (b ConnectorBackend) RunSource(ctx context.Context, in RunSourceInput) (RunSourceOutput, error) {
	in.SourceID = strings.TrimSpace(in.SourceID)
	if (in.SourceID == "") == (in.JobID == 0) || (in.JobID != 0 && (in.Refresh || len(in.Params) != 0)) {
		return RunSourceOutput{}, invalidArgs("provide source_id with params/refresh, or job_id for an existing result")
	}
	if in.ExportFormat == "" {
		in.ExportFormat = "json"
	}
	if in.ExportFormat != "json" && in.ExportFormat != "csv" && in.ExportFormat != "markdown" {
		return RunSourceOutput{}, invalidArgs("export_format must be json, csv or markdown")
	}
	wait, err := waitMilliseconds(in.WaitSeconds, 8, 60)
	if err != nil {
		return RunSourceOutput{}, err
	}
	if in.Cursor != "" && (in.JobID == 0 || in.ExportFormat == "csv") {
		return RunSourceOutput{}, invalidArgs("cursor is only supported for an existing job's JSON or Markdown view")
	}
	query := pipeline.RecordQuery{
		Fields: in.Fields, GroupBy: in.GroupBy, GroupPrefix: in.GroupPrefix, OrderBy: in.OrderBy,
		Limit: in.Limit, MaxFieldChars: in.MaxFieldChars, IncludeProvenance: in.IncludeProvenance,
	}
	for _, f := range in.Filter {
		query.Where = append(query.Where, pipeline.FilterCondition(f))
	}
	rawQuery, err := json.Marshal(query)
	if err != nil || len(rawQuery) > 4096 {
		return RunSourceOutput{}, invalidArgs("view definition must fit 4096 bytes")
	}

	out := RunSourceOutput{}
	if in.SourceID != "" {
		if _, _, err := b.Service.SourceViewQuery(ctx, in.SourceID, 0, query); err != nil {
			return out, err
		}
		res, err := b.Service.RunConnector(ctx, connector.RunConnectorInput{
			SourceID: in.SourceID, Params: in.Params, FreshnessTTLSec: 3600, ForceRefresh: in.Refresh,
			WaitMS: wait, RequireJob: true,
		}, RequestBaseURL(ctx))
		if err != nil {
			return out, err
		}
		out.HitType, in.JobID = res.HitType, res.JobID
	}
	jobWait := time.Duration(0)
	if in.SourceID == "" && in.WaitSeconds != nil {
		jobWait = time.Duration(wait) * time.Millisecond
	}
	progress, err := b.Service.JobProgress(ctx, in.JobID, jobWait)
	if err != nil {
		return out, err
	}
	out.JobProgress = progress
	if !progress.Terminal {
		out.Status = taskmodel.StatusRunning
	}
	if progress.Status != taskmodel.StatusSucceeded {
		return out, nil
	}
	viewKey := contract.HashJSON([]any{progress.JobID, string(rawQuery), in.ExportFormat})
	offset := 0
	if in.Cursor != "" {
		var key, pos string
		key, pos, _ = strings.Cut(in.Cursor, ".")
		offset, err = strconv.Atoi(pos)
		if key != viewKey || err != nil || offset < 0 {
			return RunSourceOutput{}, invalidArgs("cursor does not match this job and view")
		}
	}
	pageSize := pipeline.DefaultMCPPageSize
	if in.Limit > 0 && in.Limit < pageSize {
		pageSize = in.Limit
	}
	viewQuery := query
	if in.ExportFormat != "csv" && strings.TrimSpace(query.GroupBy) == "" && in.Limit > 0 {
		// Fetch one row beyond the requested page so next_cursor accurately indicates more pages,
		// while preserving canShortCircuit for >5000-row tables when order_by is omitted.
		viewQuery.Limit = offset + pageSize + 1
	}
	view, err := b.Service.ProjectJobView(ctx, progress, viewQuery)
	if err != nil {
		return RunSourceOutput{}, err
	}
	out.Columns, out.CaptureRefs = view.Columns, view.CaptureRefs
	out.TotalMatched = view.Matched
	out.RowCount = len(view.Rows)
	if in.ExportFormat == "csv" {
		encodedView := base64.RawURLEncoding.EncodeToString(rawQuery)
		rawExportURL := fmt.Sprintf("%s/api/v1/jobs/%d/export?format=csv&view=%s", strings.TrimRight(RequestBaseURL(ctx), "/"), progress.JobID, encodedView)
		out.ExportURL = contract.AttachExportTicket(ctx, rawExportURL, progress.JobID, "csv", encodedView, contract.ExportTicketTTL())
		out.Preview = view.Preview(0, min(5, len(view.Rows)), in.MaxFieldChars)
		return out, nil
	}
	if offset > len(view.Rows) {
		return RunSourceOutput{}, invalidArgs("cursor is outside this view")
	}
	rows := view.Preview(offset, min(len(view.Rows), offset+pageSize), in.MaxFieldChars)
	used := 0
	for i, row := range rows {
		encoded, _ := json.Marshal(row)
		used += len(encoded) + 1
		if i > 0 && used > pipeline.DefaultMCPSafetyMaxBytes {
			rows = rows[:i]
			break
		}
	}
	out.RowCount = len(rows)
	if in.ExportFormat == "markdown" {
		out.Markdown = view.Markdown(rows)
	} else if strings.TrimSpace(query.GroupBy) != "" {
		out.Groups = rows
	} else {
		out.Records = rows
	}
	if next := offset + len(rows); next < len(view.Rows) {
		out.NextCursor = viewKey + "." + strconv.Itoa(next)
	}
	return out, nil
}

func invalidArgs(message string) error {
	return &ToolFailure{Code: "INVALID_ARGUMENTS", Message: message}
}

func waitMilliseconds(seconds *int, defaultValue, capValue int) (int, error) {
	if seconds == nil {
		return defaultValue * 1000, nil
	}
	if *seconds < 0 || *seconds > capValue {
		return 0, invalidArgs(fmt.Sprintf("wait_seconds must be between 0 and %d", capValue))
	}
	return *seconds * 1000, nil
}
