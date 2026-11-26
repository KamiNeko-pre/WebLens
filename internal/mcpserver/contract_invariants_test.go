package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gorelay/internal/acquisition"
	"gorelay/internal/connector"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/probe"
	"gorelay/internal/repository"
	"gorelay/internal/testdb"
)

// TestV3ToolSchemasCompleteAndZeroLegacyLeak enforces Class 1 contract invariants
// across all 6 v3 MCP tools:
//  1. Every top-level input property across all 6 tools has a non-empty description.
//  2. Zero legacy v2 tool names appear in any v3 tool description or recovery hint.
//  3. FilterConditionInput does not force "value" as required (unary ops exists/is_null).
func TestV3ToolSchemasCompleteAndZeroLegacyLeak(t *testing.T) {
	db := testdb.Open(t)
	if err := connector.Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	gov, err := fetchgov.NewSafeClient(fetchgov.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer gov.Close()
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(NewHandlerWithOptions(ConnectorBackend{Service: svc}, "", nil, HandlerOptions{V3Only: true}))
	defer server.Close()

	ctx := t.Context()
	client := mcp.NewClient(&mcp.Implementation{Name: "invariant-test", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	list, err := session.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		t.Fatal(err)
	}
	legacyNames := []string{"gorelay_deploy_and_run", "gorelay_probe_source", "gorelay_run_connector", "gorelay_get_job_data", "gorelay_list_sources", "gorelay_search_evidence"}
	if len(list.Tools) != 6 {
		t.Fatalf("expected 6 v3 tools, got %d", len(list.Tools))
	}

	for _, tl := range list.Tools {
		for _, legacy := range legacyNames {
			if strings.Contains(tl.Description, legacy) {
				t.Errorf("v3 tool %s description leaks legacy tool name %q", tl.Name, legacy)
			}
		}
		rawSchema, err := json.Marshal(tl.InputSchema)
		if err != nil {
			t.Fatalf("marshal schema for %s: %v", tl.Name, err)
		}
		var schema map[string]any
		if err := json.Unmarshal(rawSchema, &schema); err != nil {
			t.Fatalf("unmarshal schema for %s: %v", tl.Name, err)
		}
		props, _ := schema["properties"].(map[string]any)
		for propName, rawProp := range props {
			propMap, _ := rawProp.(map[string]any)
			desc, _ := propMap["description"].(string)
			if strings.TrimSpace(desc) == "" {
				t.Errorf("v3 tool %s property %q is missing a schema description", tl.Name, propName)
			}
			for _, legacy := range legacyNames {
				if strings.Contains(desc, legacy) {
					t.Errorf("v3 tool %s property %q description leaks legacy tool name %q", tl.Name, propName, legacy)
				}
			}
		}

		// Verify FilterConditionInput does NOT require "value" so unary ops (exists/is_null) work cleanly.
		if tl.Name == "gorelay_run_source" {
			filterProp, _ := props["filter"].(map[string]any)
			items, _ := filterProp["items"].(map[string]any)
			reqRaw, _ := items["required"].([]any)
			var req []string
			for _, r := range reqRaw {
				if s, ok := r.(string); ok {
					req = append(req, s)
				}
			}
			if slices.Contains(req, "value") {
				t.Errorf("gorelay_run_source filter.items.required must NOT include 'value' (breaks unary exists/is_null), got %v", req)
			}
		}
	}

	for _, toolName := range []string{"gorelay_fetch", "gorelay_evidence", "gorelay_probe", "gorelay_deploy", "gorelay_status", "gorelay_run_source"} {
		for _, step := range defaultRecovery[toolName] {
			for _, legacy := range legacyNames {
				if strings.Contains(step, legacy) {
					t.Errorf("defaultRecovery[%q] leaks legacy tool name %q: %q", toolName, legacy, step)
				}
			}
		}
	}
}

// TestProbeDraftPaginationEnumContractInvariant verifies that every JSON pagination
// hint produced by SummarizeJSON/Probe maps to a valid APISpec.Pagination enum
// accepted by gorelay_deploy, and that tuple-root JSON arrays ([meta, [rows]]) are discovered.
func TestProbeDraftPaginationEnumContractInvariant(t *testing.T) {
	allowed := map[string]bool{"none": true, "page": true, "offset": true, "cursor": true}
	cases := []struct {
		name      string
		payload   string
		wantPath  string
		wantPag   string
		wantCount int
	}{
		{
			name:      "crates_meta_next_page",
			payload:   `{"versions":[{"id":1,"num":"1.0.0"}],"meta":{"total":10,"next_page":"?page=2"}}`,
			wantPath:  "/versions",
			wantPag:   "page",
			wantCount: 1,
		},
		{
			name:      "datatracker_meta_next",
			payload:   `{"meta":{"limit":25,"next":"/api/v1/doc/?offset=25","offset":0},"objects":[{"id":1,"name":"rfc9114"}]}`,
			wantPath:  "/objects",
			wantPag:   "cursor",
			wantCount: 1,
		},
		{
			name:      "pagination_next_cursor",
			payload:   `{"pagination":{"next_cursor":"abc"},"items":[{"id":"a","v":1}]}`,
			wantPath:  "/items",
			wantPag:   "cursor",
			wantCount: 1,
		},
		{
			name:      "worldbank_tuple_root_array",
			payload:   `[{"page":1,"pages":8,"per_page":50,"total":390},[{"country":{"id":"US","value":"United States"},"date":"2024","value":78.89},{"country":{"id":"JP","value":"Japan"},"date":"2024","value":84.04}]]`,
			wantPath:  "/1",
			wantPag:   "page",
			wantCount: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sum, err := probe.SummarizeJSON([]byte(tc.payload))
			if err != nil {
				t.Fatalf("SummarizeJSON failed: %v", err)
			}
			if sum.ItemsPath != tc.wantPath || sum.ItemCount != tc.wantCount {
				t.Fatalf("unexpected summary path=%q count=%d (want %q, %d): %+v", sum.ItemsPath, sum.ItemCount, tc.wantPath, tc.wantCount, sum)
			}
			normPag := probe.NormalizeAPIPagination(sum.PaginationHint)
			if !allowed[normPag] {
				t.Fatalf("NormalizeAPIPagination(%q) = %q is NOT in deploy enum", sum.PaginationHint, normPag)
			}
			if normPag != tc.wantPag {
				t.Fatalf("NormalizeAPIPagination(%q) = %q, want %q", sum.PaginationHint, normPag, tc.wantPag)
			}
		})
	}
}

// TestRunSourceFilterTruthTablePaginationAndCleanErrors enforces Class 2 invariants
// end-to-end through ConnectorBackend.RunSource on real MySQL:
//  1. exists / is_null honor omitted, true, AND false (inversion), and reject non-bool values.
//  2. limit without order_by reports true full total_matched AND emits working next_cursor.
//  3. Cursor mismatch errors return zero status/counts (never leaking status="succeeded").
func TestRunSourceFilterTruthTablePaginationAndCleanErrors(t *testing.T) {
	db := testdb.Open(t)
	if err := repository.MigrateTasks(db); err != nil {
		t.Fatal(err)
	}
	if err := connector.Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}

	// Build a 25-row API payload where 15 rows have a note and 10 rows have null/empty note.
	items := make([]map[string]any, 0, 25)
	for i := 1; i <= 25; i++ {
		row := map[string]any{"id": fmt.Sprintf("item-%02d", i), "rank": i}
		if i <= 15 {
			row["note"] = fmt.Sprintf("note-%02d", i)
		} else if i <= 20 {
			row["note"] = nil
		} else {
			row["note"] = ""
		}
		items = append(items, row)
	}
	payload, _ := json.Marshal(map[string]any{"items": items})

	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return stubJSONRequester{body: string(payload)}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer gov.Close()
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	backend := ConnectorBackend{Service: svc}
	ctx := context.Background()

	dryFalse := false
	dep, err := backend.Deploy(ctx, DeployInput{
		SourceID: "class2_invariants_src",
		APISpec: &APISpecInput{
			URLTemplate: "https://api.example.org/items",
			ItemsPath:   "/items",
			Pagination:  "none",
		},
		OutputSchema: &OutputSchemaInput{
			Fields: []OutputFieldInput{
				{Name: "id", Type: "string", Required: true},
				{Name: "rank", Type: "integer", Required: true},
				{Name: "note", Type: "string"},
			},
			EntityKeys: []string{"id"},
		},
		DryRun: &dryFalse,
	})
	if err != nil || dep.JobID == 0 {
		t.Fatalf("deploy failed: res=%+v err=%v", dep, err)
	}

	// 1. Unary filter full truth table (15 present, 10 missing/null/empty).
	truthCases := []struct {
		name string
		cond FilterConditionInput
		want int
	}{
		{"exists_omitted", FilterConditionInput{Field: "note", Op: "exists"}, 15},
		{"exists_true", FilterConditionInput{Field: "note", Op: "exists", Value: true}, 15},
		{"exists_false", FilterConditionInput{Field: "note", Op: "exists", Value: false}, 10},
		{"is_null_omitted", FilterConditionInput{Field: "note", Op: "is_null"}, 10},
		{"is_null_true", FilterConditionInput{Field: "note", Op: "is_null", Value: true}, 10},
		{"is_null_false", FilterConditionInput{Field: "note", Op: "is_null", Value: false}, 15},
	}
	for _, tc := range truthCases {
		res, err := backend.RunSource(ctx, RunSourceInput{
			JobID:  dep.JobID,
			Filter: []FilterConditionInput{tc.cond},
			Limit:  5, // Also verifies total_matched is NOT truncated to limit=5 without order_by!
		})
		if err != nil {
			t.Fatalf("%s failed: %v", tc.name, err)
		}
		if res.RowCount != 5 || res.TotalMatched != tc.want {
			t.Fatalf("%s: got row_count=%d total_matched=%d, want row_count=5 total_matched=%d", tc.name, res.RowCount, res.TotalMatched, tc.want)
		}
		if res.NextCursor == "" {
			t.Fatalf("%s: expected non-empty next_cursor when limit=5 < total_matched=%d", tc.name, tc.want)
		}
	}

	// Invalid non-boolean value on exists must error, never silently ignore.
	if _, err := backend.RunSource(ctx, RunSourceInput{
		JobID:  dep.JobID,
		Filter: []FilterConditionInput{{Field: "note", Op: "exists", Value: 123}},
	}); err == nil {
		t.Fatal("expected error for non-boolean value on exists operator")
	}

	// 2. Follow next_cursor with fixed limit=7 across all 25 rows without duplicates.
	seenIDs := make(map[string]bool)
	cursor := ""
	pages := 0
	for {
		pages++
		res, err := backend.RunSource(ctx, RunSourceInput{
			JobID:  dep.JobID,
			Limit:  7,
			Cursor: cursor,
		})
		if err != nil {
			t.Fatalf("page %d failed: %v", pages, err)
		}
		if res.TotalMatched != 25 {
			t.Fatalf("page %d total_matched=%d, want 25", pages, res.TotalMatched)
		}
		for _, r := range res.Records {
			id, _ := r["id"].(string)
			if seenIDs[id] {
				t.Fatalf("duplicate row %q on page %d", id, pages)
			}
			seenIDs[id] = true
		}
		if res.NextCursor == "" {
			break
		}
		cursor = res.NextCursor
		if pages > 10 {
			t.Fatal("infinite cursor loop")
		}
	}
	if len(seenIDs) != 25 || pages != 4 {
		t.Fatalf("expected 25 unique rows across 4 pages (7+7+7+4), got %d rows in %d pages", len(seenIDs), pages)
	}

	// 3. Mismatched cursor error must NOT leak status="succeeded" or fake counts.
	badOut, badErr := backend.RunSource(ctx, RunSourceInput{
		JobID:  dep.JobID,
		Limit:  5,
		Cursor: "deadbeef.10",
	})
	if badErr == nil {
		t.Fatal("expected invalid cursor error")
	}
	if badOut.Status != "" || badOut.RowCount != 0 || badOut.TotalMatched != 0 {
		t.Fatalf("cursor error leaked stale output fields: %+v", badOut)
	}
}

type stubJSONRequester struct{ body string }

func (s stubJSONRequester) FetchRequest(_ context.Context, opts acquisition.RequestOptions) (acquisition.Response, error) {
	if strings.HasSuffix(opts.URL, "/robots.txt") {
		return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
	}
	return acquisition.Response{
		Body: s.body,
		Receipt: acquisition.Receipt{
			URL:     opts.URL,
			Status:  200,
			Headers: map[string]string{"content-type": "application/json"},
		},
	}, nil
}

func (s stubJSONRequester) Close() {}
