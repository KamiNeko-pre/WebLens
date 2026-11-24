package contract

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

func TestOutputAndParameterContracts(t *testing.T) {
	rawOut, schema, err := NormalizeOutputSchema(json.RawMessage(`{
		"entity_keys": ["id"],
		"fields": [
			{"name": "title", "type": "string", "required": true},
			{"name": "id", "type": "string", "required": true},
			{"name": "stars", "type": "integer"}
		]
	}`))
	if err != nil {
		t.Fatalf("NormalizeOutputSchema failed: %v", err)
	}
	if rawOut == "" || len(schema.Fields) != 3 || schema.Fields[0].Name != "id" {
		t.Fatalf("unexpected normalized output schema: %+v", schema)
	}

	paramSchema, err := NormalizeParameterContract(nil, map[string]any{"org": "golang", "page": 1})
	if err != nil {
		t.Fatalf("NormalizeParameterContract failed: %v", err)
	}
	if err := ValidateParameters(paramSchema, map[string]any{"org": "golang", "page": 1}); err != nil {
		t.Fatalf("valid params rejected: %v", err)
	}
	if err := ValidateParameters(paramSchema, map[string]any{"org": "golang"}); err == nil {
		t.Fatal("missing required parameter was accepted")
	}
}

func TestTraceIDExtractionAndContext(t *testing.T) {
	h := http.Header{}
	h.Set(TraceParentHeader, "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01")
	if got := ExtractTraceIDFromHeaders(h); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("unexpected W3C traceparent extraction: %q", got)
	}
	h.Del(TraceParentHeader)
	h.Set(TraceIDHeader, "trace_custom_1234")
	if got := ExtractTraceIDFromHeaders(h); got != "trace_custom_1234" {
		t.Fatalf("unexpected X-Trace-Id extraction: %q", got)
	}
	h.Set(TraceIDHeader, "bad\r\nheader")
	if got := ExtractTraceIDFromHeaders(h); got != "" {
		t.Fatalf("unsafe trace id was not rejected: %q", got)
	}
	ctx, tid := EnsureTraceID(context.Background())
	if len(tid) != 32 || TraceIDFromContext(ctx) != tid {
		t.Fatalf("EnsureTraceID mismatch: tid=%q ctx=%q", tid, TraceIDFromContext(ctx))
	}
}
