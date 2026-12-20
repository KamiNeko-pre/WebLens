package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gorelay/internal/connector"
	"gorelay/internal/contract"
)

type Backend interface {
	ListSources(context.Context, ListSourcesInput) (ListSourcesOutput, error)
	ProbeSource(context.Context, ProbeSourceInput) (ProbeSourceOutput, error)
	DeployAndRun(context.Context, DeployAndRunInput) (ExecutionOutput, error)
	RunConnector(context.Context, RunConnectorInput) (ExecutionOutput, error)
	GetJobData(context.Context, JobDataInput) (ExecutionOutput, error)
	SearchEvidence(context.Context, SearchEvidenceInput) (SearchEvidenceOutput, error)
}

type captureBackend interface {
	FetchPage(context.Context, connector.FetchPageInput) (connector.FetchPageOutput, error)
	CaptureEvidence(context.Context, connector.CaptureEvidenceInput) (connector.CaptureEvidenceOutput, error)
}

type searchBackend interface {
	SearchEnabled() bool
	Search(context.Context, connector.SearchInput) (connector.SearchOutput, error)
}

type workflowBackend interface {
	Probe(context.Context, ProbeInput) (ProbeOutput, error)
	Deploy(context.Context, DeployInput) (ExecutionOutput, error)
	Status(context.Context, StatusInput) (StatusOutput, error)
	RunSource(context.Context, RunSourceInput) (RunSourceOutput, error)
}

var defaultRecovery = map[string][]string{
	"gorelay_fetch": {
		"Provide a valid public HTTP(S) url or an existing capture_ref.",
		"If plain HTTP is blocked (403/JS shell), retry with use_browser=\"always\" when browser_sidecar=on, or locate an HTML/JSON/RSS alternative for binary files.",
	},
	"gorelay_evidence": {
		"Pass capture_refs from gorelay_fetch or gorelay_run_source, content_sha256s, or a text query.",
	},
	"gorelay_probe": {
		"Provide a valid public HTTP(S) url or bare domain. Pass use_browser=\"always\" for dynamic SPA shells or detect_api=false for fast static inspection.",
	},
	"gorelay_deploy": {
		"Include output_schema (required unless rollback_to is set) alongside api_spec or lua_code, run dry_run=true first, then commit with dry_run=false.",
	},
	"gorelay_status": {
		"Pass job_id to poll an active job, or source_id/domain/keyword to inspect stored connectors and canary health.",
	},
	"gorelay_run_source": {
		"Pass source_id with required params, or job_id to project filtered rows, groups, or a signed CSV export.",
	},
	"gorelay_list_sources": {
		"Provide exact domain/url/kind filters or omit all fields to browse active connectors.",
		"Use gorelay_probe_source on discovered public URLs if no matching connector exists; for unknown targets, run a kind=discovery connector first.",
	},
	"gorelay_probe_source": {
		"Provide a valid public HTTP(S) url. Private/loopback IPs and disallowed robots.txt paths are rejected by SafeClient.",
		"If an API candidate is returned (recommended_executor=http_api), prefer gorelay_deploy_and_run with executor=http_api.",
	},
	"gorelay_deploy_and_run": {
		"Fix the reported JSON APISpec, Lua syntax/runtime error, or output_schema validation failure; failed trial runs never overwrite active versions.",
		"Set rollback_to to restore a previous healthy version.",
	},
	"gorelay_run_connector": {
		"Check params against input_schema from gorelay_list_sources.",
		"If the connector is marked degraded due to upstream schema drift, inspect drift diagnosis and deploy a new version with gorelay_deploy_and_run.",
	},
	"gorelay_get_job_data": {
		"Supply a job_id from deploy_and_run/run_connector, or a source_id with query/queries to read cached rows.",
		"Use export_urls in data for full CSV/JSON/Markdown downloads instead of paging raw records.",
	},
	"gorelay_search_evidence": {
		"Supply concrete source_ids for scoped BM25 search, or an exact snapshot_ref from record provenance.",
	},
}

func failure(err error, name, code string) *ToolFailure {
	if errors.Is(err, contract.ErrForbidden) {
		return &ToolFailure{Code: "FORBIDDEN", Message: contract.ErrForbidden.Error(), Details: map[string]any{"status_code": 403}}
	}
	var known *ToolFailure
	if errors.As(err, &known) {
		return known
	}
	return &ToolFailure{
		Code:          code,
		Message:       err.Error(),
		RecoverySteps: defaultRecovery[name],
	}
}

var compactOutputSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"schema_version": map[string]any{"type": "string"},
		"data":           map[string]any{"type": "object"},
		"error":          map[string]any{"type": "object"},
	},
}

var propertyEnums = map[string][]any{
	"kind":          {"data", "discovery"},
	"executor":      {"http_api", "lua_sandbox"},
	"use_browser":   {"auto", "always", "never"},
	"pagination":    {"none", "page", "offset", "cursor"},
	"export_format": {"json", "csv", "markdown"},
	"op":            {"eq", "ne", "gt", "gte", "lt", "lte", "contains", "icontains", "prefix", "suffix", "regex", "exists", "is_null"},
}

func attachSchemaEnums(s *jsonschema.Schema, parentProp string) {
	if s == nil {
		return
	}
	for name, prop := range s.Properties {
		if prop == nil {
			continue
		}
		if enums, ok := propertyEnums[name]; ok && prop.Type == "string" {
			prop.Enum = enums
			if name == "op" && parentProp == "filter" {
				prop.Enum = []any{"eq", "ne", "gt", "gte", "lt", "lte", "contains", "icontains", "regex", "exists", "is_null"}
			}
		} else if name == "type" && parentProp == "fields" && prop.Type == "string" {
			prop.Enum = []any{"string", "number", "integer", "boolean", "string_array"}
		}
		attachSchemaEnums(prop, name)
	}
	if s.Items != nil {
		attachSchemaEnums(s.Items, parentProp)
	}
}

func register[In, Out any](server *mcp.Server, name, description string, readOnly bool, stripQueryFields bool, handler func(context.Context, In) (Out, error)) {
	var inputSchema *jsonschema.Schema
	if s, err := jsonschema.For[In](nil); err == nil {
		attachSchemaEnums(s, "")
		if stripQueryFields && s.Properties != nil {
			delete(s.Properties, "query")
			delete(s.Properties, "queries")
		}
		inputSchema = s
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:         name,
		Description:  description,
		InputSchema:  inputSchema,
		OutputSchema: compactOutputSchema,
		Annotations:  &mcp.ToolAnnotations{ReadOnlyHint: readOnly, IdempotentHint: readOnly},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, ToolReply[Out], error) {
		out, err := handler(ctx, in)
		if err != nil {
			return &mcp.CallToolResult{IsError: true}, ToolReply[Out]{SchemaVersion: ContractVersion, Data: &out, Error: failure(err, name, "TOOL_FAILED")}, nil
		}
		return nil, ToolReply[Out]{SchemaVersion: ContractVersion, Data: &out}, nil
	})
}

const serverInstructions = `GoRelay discovers, extracts, and caches structured data from vertical sites and search APIs (never returns raw pages). Call independent tools concurrently.

Routing:
- Unknown vertical target or site search -> run or deploy a kind="discovery" connector with params to resolve candidate items/URLs first.
- Target in "Active connectors" below -> call gorelay_run_connector (instant 1h cache hit per param set, 0 HTTP). Pass params=[...] when declared. Skip gorelay_list_sources.
- Known API or HTML target -> call gorelay_deploy_and_run directly (skip gorelay_probe_source).
- Unknown layout or robots/SSRF check -> call gorelay_probe_source.
- Call gorelay_search_evidence ONLY if needed text is absent from structured fields (per-page SHA-256 hashes are already in data.snapshot_refs, indexed by row._snapshot_idx when >1 page).

Contracts:
- data.total and view matched always return full counts regardless of limit; pure group_by/extract_urls views omit rows and run over full untruncated values (extract_urls also returns markdown url_labels).
- target_url on gorelay_run_connector is isolated and read-only (never alters or degrades the stored connector; safe in parallel with cached reads).`

const serverInstructionsNoPushdown = `GoRelay discovers, extracts, and caches structured data from vertical sites and search APIs. Call independent tools concurrently.

Routing:
- Call gorelay_list_sources to inspect stored connectors, input params, and output schemas before running or deploying.
- Unknown vertical target or site search -> deploy or run a kind="discovery" connector with params to resolve candidate items/URLs first.
- Known API or HTML target -> call gorelay_deploy_and_run directly (or gorelay_probe_source for unknown layouts and robots/SSRF checks).
- Structured rows are returned paginated (mode="page", up to 16 KiB per page). When data.next_cursor is non-empty, call gorelay_get_job_data with job_id (or source_id) and cursor=next_cursor to read remaining rows.
- Call gorelay_search_evidence ONLY if needed raw text is absent from structured fields.`

func extractInputParamSpecs(schema any) []string {
	m, ok := schema.(map[string]any)
	if !ok {
		return nil
	}
	props, ok := m["properties"].(map[string]any)
	if !ok || len(props) == 0 {
		return nil
	}
	reqSet := make(map[string]bool)
	if reqRaw, ok := m["required"].([]any); ok {
		for _, item := range reqRaw {
			if name, ok := item.(string); ok {
				reqSet[name] = true
			}
		}
	} else if reqStrs, ok := m["required"].([]string); ok {
		for _, name := range reqStrs {
			reqSet[name] = true
		}
	}
	names := make([]string, 0, len(props))
	for name := range props {
		if strings.TrimSpace(name) != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	specs := make([]string, 0, len(names))
	for _, name := range names {
		if reqSet[name] {
			specs = append(specs, name+"*")
		} else {
			specs = append(specs, name+"?")
		}
	}
	return specs
}

func extractOutputFieldSpecs(schema any) []string {
	m, ok := schema.(map[string]any)
	if !ok {
		return nil
	}
	rawFields, ok := m["fields"].([]any)
	if !ok {
		return nil
	}
	specs := make([]string, 0, len(rawFields))
	for _, item := range rawFields {
		fm, ok := item.(map[string]any)
		if !ok {
			continue
		}
		name, _ := fm["name"].(string)
		if name == "" {
			continue
		}
		typ, _ := fm["type"].(string)
		switch typ {
		case "string", "source_text":
			specs = append(specs, name+":str")
		case "number":
			specs = append(specs, name+":num")
		case "integer":
			specs = append(specs, name+":int")
		case "boolean":
			specs = append(specs, name+":bool")
		case "string_array":
			specs = append(specs, name+":str[]")
		default:
			specs = append(specs, name)
		}
	}
	return specs
}

func buildLiveInstructionsWithOptions(ctx context.Context, backend Backend, opts HandlerOptions) string {
	baseInstr := serverInstructions
	_, hasWorkflow := backend.(workflowBackend)
	if opts.V3Only && opts.CaptureOnly {
		return "GoRelay Web-Fetch reads public URLs as Markdown, JSON, or text (up to 65536 bytes per call) and archives captured bodies.\n" +
			"Given a URL, call gorelay_fetch (pass focus to prioritize matching sections, or follow next_offset with capture_ref to read remaining content). " +
			"Use capture_ref with gorelay_evidence to verify exact literal or regex quotes."
	}
	v3 := opts.V3Only && hasWorkflow
	maxConnectors, maxInstructionsBytes := 20, 2048
	if v3 {
		maxConnectors, maxInstructionsBytes = 8, 1228
		search, browser := "off", "off"
		if web, ok := backend.(searchBackend); ok && web.SearchEnabled() {
			search = "on"
		}
		if real, ok := backend.(ConnectorBackend); ok && real.Service.SafeClient.HasIsolatedBrowser() {
			browser = "on"
		}
		baseInstr = "GoRelay fetches web pages, keeps evidence, and runs versioned connectors.\n" +
			"Capabilities: search=" + search + ", browser_sidecar=" + browser + ".\n" +
			"Given a URL, call gorelay_fetch. Use capture_ref with gorelay_evidence to check exact text. " +
			"For repeat collection, call gorelay_probe, then gorelay_deploy for a dry run and again with dry_run=false. " +
			"Use gorelay_run_source with an active source_id and params. For long jobs, poll gorelay_status and call gorelay_run_source with the returned job_id and desired view. " +
			"Use gorelay_status to discover sources and auth profiles."
	}
	if opts.DisableQueryPushdown {
		baseInstr = serverInstructionsNoPushdown
		maxConnectors, maxInstructionsBytes = 20, 2048
	}
	if backend == nil || opts.DisableCatalogHints || isCatalogHintsDisabled(ctx) {
		return baseInstr
	}
	if ctx == nil {
		ctx = context.Background()
	}
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	page, err := backend.ListSources(qctx, ListSourcesInput{PageSize: maxConnectors, FreshnessTTLSec: 3600})
	if err != nil {
		return baseInstr
	}
	var b strings.Builder
	b.WriteString(baseInstr)
	if real, ok := backend.(ConnectorBackend); ok && v3 && !opts.DisableQueryPushdown {
		for _, p := range real.Service.AuthorizedAuthProfiles(ctx) {
			line := fmt.Sprintf("\nAuth profile %s: %s", p.ID, strings.Join(p.Domains, ", "))
			if b.Len()+len(line)+120 > maxInstructionsBytes {
				break
			}
			b.WriteString(line)
		}
	}
	if page.Total == 0 || len(page.Connectors) == 0 {
		b.WriteString("\n\nActive connectors (0): none yet.")
		return b.String()
	}
	b.WriteString("\n\nActive connectors:")
	shown := 0
	for _, c := range page.Connectors {
		kind := c.Kind
		if kind == "" {
			kind = "data"
		}
		freshStr := "stale"
		if c.FreshCacheAvailable {
			freshStr = "fresh"
		}
		params := extractInputParamSpecs(c.InputSchema)
		paramStr := ""
		if len(params) > 0 {
			paramStr = " params=[" + strings.Join(params, ",") + "]"
		}
		fields := extractOutputFieldSpecs(c.OutputSchema)
		fieldStr := ""
		if len(fields) > 0 {
			fieldStr = " fields=[" + strings.Join(fields, ",") + "]"
		}
		line := fmt.Sprintf("\n- %s [%s, %s, %d rows, %s]%s%s url=%s",
			c.SourceID, kind, c.Executor, c.CachedRecords, freshStr, paramStr, fieldStr, c.URLPattern)
		if b.Len()+len(line)+40 > maxInstructionsBytes {
			break
		}
		b.WriteString(line)
		shown++
	}
	fmt.Fprintf(&b, "\nShowing %d/%d total.", shown, page.Total)
	return b.String()
}

func NewServer(backend Backend) *mcp.Server {
	return NewServerWithContext(context.Background(), backend)
}

func NewServerWithContext(ctx context.Context, backend Backend) *mcp.Server {
	return newServerWithInstructions(backend, buildLiveInstructionsWithOptions(ctx, backend, HandlerOptions{}), nil, nil, HandlerOptions{})
}

func newServerWithInstructions(backend Backend, instructions string, schemaCache *mcp.SchemaCache, tracer *TraceStore, opts HandlerOptions) *mcp.Server {
	version := "2.0.0"
	if opts.V3Only {
		version = "3.3.0"
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "gorelay", Version: version}, &mcp.ServerOptions{
		Instructions: instructions,
		SchemaCache:  schemaCache,
	})
	if !opts.V3Only {
		registerLegacyTools(server, backend, opts)
	}
	if captures, ok := backend.(captureBackend); ok {
		register(server, "gorelay_fetch", "Reads a public URL as focused Markdown, JSON or text and archives its captured body. Follow next_offset with capture_ref for stable paging.", true, false, captures.FetchPage)
		register(server, "gorelay_evidence", "Verifies a literal substring or explicit regex in a captured body, returning its original excerpt and capture provenance.", true, false, captures.CaptureEvidence)
	}
	if web, ok := backend.(searchBackend); ok && web.SearchEnabled() {
		register(server, "gorelay_search", "Searches the web and optionally fetches up to five results anonymously.", false, false, web.Search)
	}
	if flow, ok := backend.(workflowBackend); ok && !opts.CaptureOnly {
		register(server, "gorelay_probe", "Inspect one source and return everything needed to build a connector: kind (json_api|feed|html_static|html_spa_candidate|blocked), candidate_apis (JSON/XHR endpoints found in the page, each with method, items_path, pagination_hint and sample_row), draft_api_spec (ready-to-deploy http_api spec), recommended_executor (http_api or lua_sandbox), json_summary, dom_selectors (item CSS with counts and sample links), site_links (same-site links, optionally filtered by link_query), network_captures (browser XHR/Fetch), lua_sandbox_contract, and a short-lived probe_ref that gorelay_deploy reuses to skip refetching. Use it before writing any parser: if candidate_apis or draft_api_spec is present, deploy http_api instead of scraping HTML.", true, false, flow.Probe)
		register(server, "gorelay_deploy", "Dry run a new connector by default. Pass dry_run=false to publish the validated version, or rollback_to to restore a previous version.", false, false, flow.Deploy)
		register(server, "gorelay_status", "List connector metadata or poll a job without downloading results.", true, false, flow.Status)
		register(server, "gorelay_run_source", "Run a stored connector or retrieve a completed job's filtered rows, groups, or CSV.", false, false, flow.RunSource)
	}

	server.AddResource(&mcp.Resource{
		URI:         "gorelay://catalog",
		Name:        "Active GoRelay Connectors",
		Description: "Live catalog of published GoRelay connectors, active versions, output fields, and cached record counts.",
		MIMEType:    "application/json",
	}, func(rctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		page, err := backend.ListSources(rctx, ListSourcesInput{PageSize: 50, FreshnessTTLSec: 3600})
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(page)
		if err != nil {
			return nil, err
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      req.Params.URI,
				MIMEType: "application/json",
				Text:     string(encoded),
			}},
		}, nil
	})

	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			started := time.Now()
			result, err := next(ctx, method, req)
			call, isCall := req.(*mcp.CallToolRequest)
			toolResult, isResult := result.(*mcp.CallToolResult)
			isResult = isResult && toolResult != nil
			if method == "tools/call" && isCall && isResult && toolResult.IsError && toolResult.StructuredContent == nil {
				var messages []string
				for _, content := range toolResult.Content {
					if text, ok := content.(*mcp.TextContent); ok {
						messages = append(messages, text.Text)
					}
				}
				body := ToolReply[any]{
					SchemaVersion: ContractVersion,
					Error:         failure(fmt.Errorf("%s", strings.Join(messages, "\n")), call.Params.Name, "INVALID_ARGUMENTS"),
				}
				encoded, encodeErr := json.Marshal(body)
				if encodeErr != nil {
					return nil, encodeErr
				}
				toolResult.StructuredContent = body
				toolResult.Content = []mcp.Content{&mcp.TextContent{Text: string(encoded)}}
			}
			if tracer != nil && method == "tools/call" && isCall {
				var argsRaw, replyRaw []byte
				if call.Params != nil && len(call.Params.Arguments) > 0 {
					argsRaw = call.Params.Arguments
				}
				isErr := err != nil
				if isResult {
					if toolResult.IsError {
						isErr = true
					}
					if len(toolResult.Content) > 0 {
						if txt, ok := toolResult.Content[0].(*mcp.TextContent); ok {
							replyRaw = []byte(txt.Text)
						}
					} else if toolResult.StructuredContent != nil {
						replyRaw, _ = json.Marshal(toolResult.StructuredContent)
					}
				}
				srcID, jobID, hitType, status, errCode, truncated := extractTraceMetadata(argsRaw, replyRaw)
				if isErr && errCode == "" && err != nil {
					errCode = "RPC_ERROR"
				}
				ctxWithTrace, traceID := contract.EnsureTraceID(ctx)
				_ = ctxWithTrace
				tracer.Record(MCPTraceEntry{
					TraceID:       traceID,
					Tool:          call.Params.Name,
					SourceID:      srcID,
					JobID:         jobID,
					HitType:       hitType,
					Status:        status,
					IsError:       isErr,
					ErrorCode:     errCode,
					RequestBytes:  len(argsRaw),
					ResponseBytes: len(replyRaw),
					Truncated:     truncated,
					LatencyMS:     time.Since(started).Milliseconds(),
				})
			}
			return result, err
		}
	})
	return server
}

func registerLegacyTools(server *mcp.Server, backend Backend, opts HandlerOptions) {
	noPush := opts.DisableQueryPushdown
	listDesc := "Lists stored connectors and cached row counts. Skip if Active connectors in server instructions already lists your target."
	deployDesc := "Creates or updates a connector (pass api_spec object for JSON APIs, or Lua script in spec_or_code for HTML), validates before publishing, persists cleaned rows, and returns a receipt or query/queries view. Pass rollback_to to restore a prior version."
	runDesc := "Queries a stored connector (defaults to instant 1h cache hit, 0 HTTP) with deduplicated data.snapshot_refs. Pass query or queries for server-side filtering/sorting/grouping/URL extraction, or target_url+force_refresh=true for an isolated read-only URL check."
	jobDesc := "Polls or cancels an in-flight job by job_id, or queries cached rows by source_id."
	if opts.DisableCatalogHints {
		listDesc = "Lists stored connectors, params, schemas, and cached row counts."
	}
	if noPush {
		deployDesc = "Creates or updates a connector (pass api_spec object for JSON APIs, or Lua script in spec_or_code for HTML), validates before publishing, persists cleaned rows, and returns paginated structured rows (mode='page'). Pass rollback_to to restore a prior version."
		runDesc = "Runs a stored connector (defaults to instant 1h cache hit, 0 HTTP) and returns paginated structured rows (mode='page' with next_cursor when truncated), or target_url+force_refresh=true for an isolated read-only URL check."
		jobDesc = "Polls or cancels an in-flight job by job_id, or paginates stored structured rows using job_id (or source_id) and cursor."
	}
	register(server, "gorelay_list_sources", listDesc, true, false, backend.ListSources)
	register(server, "gorelay_probe_source", "Checks robots.txt/SSRF safety on a public URL, detects JSON APIs, and extracts sample DOM selectors.", true, false, backend.ProbeSource)
	register(server, "gorelay_deploy_and_run", deployDesc, false, noPush, backend.DeployAndRun)
	register(server, "gorelay_run_connector", runDesc, false, noPush, backend.RunConnector)
	register(server, "gorelay_get_job_data", jobDesc, false, noPush, backend.GetJobData)
	register(server, "gorelay_search_evidence", "Searches archived raw response bodies by keyword within source_ids, or reads a compact excerpt by snapshot_ref. Do not call merely to retrieve snapshot_ref.", true, false, backend.SearchEvidence)
}

type requestBaseURLKey struct{}
type requestIsInitKey struct{}

func RequestBaseURL(ctx context.Context) string {
	base, _ := ctx.Value(requestBaseURLKey{}).(string)
	return base
}

func isHandshakeMethod(method string) bool {
	return method == "initialize" || method == "server/discover"
}

func isInitializeRequest(r *http.Request) bool {
	if r == nil || r.Method != http.MethodPost || r.Body == nil {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return false
	}
	if trimmed[0] == '[' {
		var batch []struct {
			Method string `json:"method"`
		}
		if json.Unmarshal(trimmed, &batch) == nil {
			for _, item := range batch {
				if isHandshakeMethod(item.Method) {
					return true
				}
			}
		}
		return false
	}
	var rpc struct {
		Method string `json:"method"`
	}
	return json.Unmarshal(trimmed, &rpc) == nil && isHandshakeMethod(rpc.Method)
}

func NewHandler(backend Backend, publicBaseURL string) http.Handler {
	return NewHandlerWithTracer(backend, publicBaseURL, nil)
}

func NewHandlerWithTracer(backend Backend, publicBaseURL string, tracer *TraceStore) http.Handler {
	return newHandlerWithTracerOptions(backend, publicBaseURL, tracer, HandlerOptions{})
}

func newHandlerWithTracerOptions(backend Backend, publicBaseURL string, tracer *TraceStore, opts HandlerOptions) http.Handler {
	schemaCache := mcp.NewSchemaCache()
	baseInstr := serverInstructions
	if opts.DisableQueryPushdown {
		baseInstr = serverInstructionsNoPushdown
	}
	baseServer := newServerWithInstructions(backend, baseInstr, schemaCache, tracer, opts)
	transport := mcp.NewStreamableHTTPHandler(
		func(r *http.Request) *mcp.Server {
			if isInit, _ := r.Context().Value(requestIsInitKey{}).(bool); isInit {
				return newServerWithInstructions(backend, buildLiveInstructionsWithOptions(r.Context(), backend, opts), schemaCache, tracer, opts)
			}
			return baseServer
		},
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, PropagateRequestCancellation: true},
	)
	protected := http.NewCrossOriginProtection().Handler(transport)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base := strings.TrimRight(publicBaseURL, "/")
		if base == "" {
			scheme := "http"
			if r.TLS != nil {
				scheme = "https"
			}
			base = scheme + "://" + r.Host
		}
		traceID := contract.ExtractTraceIDFromHeaders(r.Header)
		if traceID == "" {
			traceID = contract.RandomToken()
		}
		w.Header().Set(contract.TraceIDHeader, traceID)
		isInit := isInitializeRequest(r)
		ctx := contract.WithTraceID(r.Context(), traceID)
		ctx = context.WithValue(ctx, requestBaseURLKey{}, base)
		ctx = context.WithValue(ctx, requestIsInitKey{}, isInit)
		protected.ServeHTTP(w, r.WithContext(ctx))
	})
}
