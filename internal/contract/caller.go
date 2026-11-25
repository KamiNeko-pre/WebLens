package contract

import (
	"context"
	"errors"
	"slices"
	"strings"
)

var ErrForbidden = errors.New("caller is not authorized for this resource")

type Caller struct {
	ID              string   `json:"caller_id"`
	AllowedProfiles []string `json:"allowed_profiles"`
	ReadOnly        bool     `json:"read_only,omitempty"`
}

type callerContextKey struct{}

func WithCaller(ctx context.Context, caller Caller) context.Context {
	return context.WithValue(ctx, callerContextKey{}, caller)
}

func CallerFromContext(ctx context.Context) (Caller, bool) {
	if ctx == nil {
		return Caller{}, false
	}
	caller, ok := ctx.Value(callerContextKey{}).(Caller)
	return caller, ok
}

func AuthorizeProfile(ctx context.Context, profile string) error {
	caller, limited := CallerFromContext(ctx)
	if limited && !slices.Contains(caller.AllowedProfiles, strings.ToLower(strings.TrimSpace(profile))) {
		return ErrForbidden
	}
	return nil
}

// AuthorizeWrite rejects callers configured with read_only=true from mutating
// connectors or triggering new upstream collection jobs while allowing them to
// read catalogs, existing job views, exports, and archived evidence.
func AuthorizeWrite(ctx context.Context) error {
	if caller, limited := CallerFromContext(ctx); limited && caller.ReadOnly {
		return ErrForbidden
	}
	return nil
}
