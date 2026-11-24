package mcpserver

import (
	"context"
	"net/http"
)

// HandlerOptions toggles optional prompt/query capabilities on an MCP endpoint
// for controlled self-ablation experiments (all capabilities enabled by default).
type HandlerOptions struct {
	DisableCatalogHints  bool
	DisableQueryPushdown bool
}

type disableCatalogHintsKey struct{}

func isCatalogHintsDisabled(ctx context.Context) bool {
	v, _ := ctx.Value(disableCatalogHintsKey{}).(bool)
	return v
}

// NewHandlerWithOptions builds a Streamable HTTP MCP handler with configurable
// self-ablation toggles for dynamic catalog hints and server-side query pushdown.
func NewHandlerWithOptions(backend Backend, publicBaseURL string, tracer *TraceStore, opts HandlerOptions) http.Handler {
	eff := backend
	if opts.DisableQueryPushdown {
		eff = &ablationBackend{inner: backend}
	}
	base := NewHandlerWithTracer(eff, publicBaseURL, tracer)
	if !opts.DisableCatalogHints {
		return base
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), disableCatalogHintsKey{}, true)
		base.ServeHTTP(w, r.WithContext(ctx))
	})
}

type ablationBackend struct {
	inner Backend
}

func (a *ablationBackend) ListSources(ctx context.Context, in ListSourcesInput) (ListSourcesOutput, error) {
	return a.inner.ListSources(ctx, in)
}

func (a *ablationBackend) ProbeSource(ctx context.Context, in ProbeSourceInput) (ProbeSourceOutput, error) {
	return a.inner.ProbeSource(ctx, in)
}

func (a *ablationBackend) SearchEvidence(ctx context.Context, in SearchEvidenceInput) (SearchEvidenceOutput, error) {
	return a.inner.SearchEvidence(ctx, in)
}

func (a *ablationBackend) DeployAndRun(ctx context.Context, in DeployAndRunInput) (ExecutionOutput, error) {
	hadQuery := in.Query != nil || len(in.Queries) > 0
	in.Query = nil
	in.Queries = nil
	out, err := a.inner.DeployAndRun(ctx, in)
	if err != nil || !hadQuery || !out.Terminal || (out.Status != "succeeded" && out.HitType != "cache_hit") {
		return out, err
	}
	if rawOut, rawErr := a.inner.GetJobData(ctx, JobDataInput{SourceID: out.SourceID, JobID: out.JobID}); rawErr == nil && rawOut.Data != nil {
		out.Data = rawOut.Data
	}
	return out, nil
}

func (a *ablationBackend) RunConnector(ctx context.Context, in RunConnectorInput) (ExecutionOutput, error) {
	hadQuery := in.Query != nil || len(in.Queries) > 0
	in.Query = nil
	in.Queries = nil
	out, err := a.inner.RunConnector(ctx, in)
	if err != nil || !hadQuery || !out.Terminal || (out.Status != "succeeded" && out.HitType != "cache_hit") {
		return out, err
	}
	if rawOut, rawErr := a.inner.GetJobData(ctx, JobDataInput{SourceID: out.SourceID, JobID: out.JobID}); rawErr == nil && rawOut.Data != nil {
		out.Data = rawOut.Data
	}
	return out, nil
}

func (a *ablationBackend) GetJobData(ctx context.Context, in JobDataInput) (ExecutionOutput, error) {
	in.Query = nil
	in.Queries = nil
	return a.inner.GetJobData(ctx, in)
}
