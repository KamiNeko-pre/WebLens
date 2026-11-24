package mcpserver

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gorelay/internal/connector"
	"gorelay/internal/pipeline"
)

type ablationStubBackend struct {
	sources  []connector.ConnectorView
	lastRunQ *pipeline.RecordQuery
	gotRaw   bool
}

func (s *ablationStubBackend) ListSources(context.Context, ListSourcesInput) (ListSourcesOutput, error) {
	return connector.ListSourcesPage{Connectors: s.sources, Total: int64(len(s.sources))}, nil
}

func (s *ablationStubBackend) ProbeSource(context.Context, ProbeSourceInput) (ProbeSourceOutput, error) {
	return ProbeSourceOutput{}, nil
}

func (s *ablationStubBackend) DeployAndRun(ctx context.Context, in DeployAndRunInput) (ExecutionOutput, error) {
	return s.RunConnector(ctx, RunConnectorInput{
		SourceID: in.SourceID,
		Query:    in.Query,
		Queries:  in.Queries,
	})
}

func (s *ablationStubBackend) RunConnector(_ context.Context, in RunConnectorInput) (ExecutionOutput, error) {
	if in.Query != nil {
		s.lastRunQ = &pipeline.RecordQuery{Limit: in.Query.Limit}
	} else {
		s.lastRunQ = nil
	}
	return ExecutionOutput{
		SourceID: in.SourceID,
		JobID:    42,
		Status:   "succeeded",
		HitType:  "cache_hit",
		Terminal: true,
		Data: &pipeline.DeliveredPage{
			Mode:     "receipt",
			Returned: 0,
		},
	}, nil
}

func (s *ablationStubBackend) GetJobData(_ context.Context, in JobDataInput) (ExecutionOutput, error) {
	s.gotRaw = in.RawPage
	return ExecutionOutput{
		SourceID: "demo",
		JobID:    42,
		Status:   "succeeded",
		Terminal: true,
		Data: &pipeline.DeliveredPage{
			Mode:     "page",
			Returned: 2,
			Records: []map[string]any{
				{"id": "1", "body": "full raw row 1"},
				{"id": "2", "body": "full raw row 2"},
			},
		},
	}, nil
}

func (s *ablationStubBackend) SearchEvidence(context.Context, SearchEvidenceInput) (SearchEvidenceOutput, error) {
	return SearchEvidenceOutput{}, nil
}

func TestAblationHandlerDisablesCatalogAndQueryPushdown(t *testing.T) {
	stub := &ablationStubBackend{
		sources: []connector.ConnectorView{
			{SourceID: "nowcoder_intern", Kind: "discovery", Domain: "www.nowcoder.com"},
		},
	}

	fullSrv := httptest.NewServer(NewHandlerWithOptions(stub, "", nil, HandlerOptions{}))
	defer fullSrv.Close()
	ablSrv := httptest.NewServer(NewHandlerWithOptions(stub, "", nil, HandlerOptions{
		DisableCatalogHints:  true,
		DisableQueryPushdown: true,
	}))
	defer ablSrv.Close()

	ctx := context.Background()
	c1 := mcp.NewClient(&mcp.Implementation{Name: "test-full", Version: "1.0"}, nil)
	s1, err := c1.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: fullSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	if !strings.Contains(s1.InitializeResult().Instructions, "nowcoder_intern") {
		t.Fatalf("expected live catalog hint in full handler, got %q", s1.InitializeResult().Instructions)
	}

	c2 := mcp.NewClient(&mcp.Implementation{Name: "test-abl", Version: "1.0"}, nil)
	s2, err := c2.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: ablSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if strings.Contains(s2.InitializeResult().Instructions, "nowcoder_intern") {
		t.Fatalf("expected catalog hints disabled in ablation handler, got %q", s2.InitializeResult().Instructions)
	}
	if strings.Contains(s2.InitializeResult().Instructions, "group_by/extract_urls") {
		t.Fatalf("expected ablation instructions not to advertise disabled query pushdown, got %q", s2.InitializeResult().Instructions)
	}
	toolsRes, err := s2.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range toolsRes.Tools {
		if tl.Name == "gorelay_run_connector" || tl.Name == "gorelay_deploy_and_run" || tl.Name == "gorelay_get_job_data" {
			if m, ok := tl.InputSchema.(map[string]any); ok {
				if props, ok := m["properties"].(map[string]any); ok {
					if _, hasQ := props["query"]; hasQ {
						t.Fatalf("expected query stripped from ablation tool %s schema", tl.Name)
					}
					if _, hasQs := props["queries"]; hasQs {
						t.Fatalf("expected queries stripped from ablation tool %s schema", tl.Name)
					}
				}
			}
		}
	}

	res, err := s2.CallTool(ctx, &mcp.CallToolParams{
		Name: "gorelay_run_connector",
		Arguments: map[string]any{
			"source_id": "demo",
		},
	})
	if err != nil || res.IsError {
		t.Fatalf("ablation RunConnector failed: res=%+v err=%v", res, err)
	}
	if stub.lastRunQ != nil {
		t.Fatalf("expected query pushdown stripped in ablation backend, got %+v", stub.lastRunQ)
	}
	if !stub.gotRaw {
		t.Fatalf("expected ablation backend to pass RawPage=true for real paginated row delivery")
	}
}
