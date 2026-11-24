package contract

import (
	"context"
	"net/http"
	"strings"
)

const (
	TraceIDHeader     = "X-Trace-Id"
	TraceParentHeader = "traceparent"
)

type traceIDCtxKey struct{}

// WithTraceID attaches traceID to ctx when valid; otherwise returns ctx unchanged.
func WithTraceID(ctx context.Context, traceID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	norm := NormalizeTraceID(traceID)
	if norm == "" {
		return ctx
	}
	return context.WithValue(ctx, traceIDCtxKey{}, norm)
}

// TraceIDFromContext extracts the attached trace ID or returns "".
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tid, _ := ctx.Value(traceIDCtxKey{}).(string)
	return tid
}

// EnsureTraceID returns the context's existing trace ID or generates a fresh 32-hex W3C trace ID.
func EnsureTraceID(ctx context.Context) (context.Context, string) {
	if tid := TraceIDFromContext(ctx); tid != "" {
		return ctx, tid
	}
	tid := RandomToken()
	return WithTraceID(ctx, tid), tid
}

// ExtractTraceIDFromHeaders parses W3C traceparent or X-Trace-Id headers safely.
func ExtractTraceIDFromHeaders(h http.Header) string {
	if h == nil {
		return ""
	}
	if tp := strings.TrimSpace(h.Get(TraceParentHeader)); tp != "" {
		parts := strings.Split(tp, "-")
		if len(parts) >= 2 && isHexString(parts[1], 32) {
			return strings.ToLower(parts[1])
		}
	}
	return NormalizeTraceID(h.Get(TraceIDHeader))
}

// NormalizeTraceID validates incoming trace identifiers to prevent log/header injection.
func NormalizeTraceID(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) < 8 || len(s) > 64 {
		return ""
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '-' || r == '_') {
			return ""
		}
	}
	return s
}

func isHexString(s string, wantLen int) bool {
	if len(s) != wantLen {
		return false
	}
	allZero := true
	for _, r := range s {
		isHex := (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')
		if !isHex {
			return false
		}
		if r != '0' {
			allZero = false
		}
	}
	return !allZero
}
