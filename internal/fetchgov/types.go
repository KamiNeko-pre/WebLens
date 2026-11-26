package fetchgov

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"gorelay/internal/acquisition"
)

const (
	DefaultMaxBodyBytes     int64   = 5 * 1024 * 1024
	DefaultRobotsTTL                = time.Hour
	DefaultRequestsPerSec   float64 = 2.0
	DefaultBurst                    = 4
	DefaultCircuitThreshold         = 2
	DefaultCircuitCooldown          = 60 * time.Second
)

const (
	ErrCodeSSRFBlocked         = "SSRF_BLOCKED"
	ErrCodeRobotsDisallowed    = "ROBOTS_DISALLOWED"
	ErrCodeRateLimited         = "RATE_LIMITED"
	ErrCodeChallengeBlocked    = "CHALLENGE_BLOCKED"
	ErrCodeAuthRequired        = "AUTH_REQUIRED"
	ErrCodeCircuitOpen         = "CIRCUIT_OPEN"
	ErrCodeContentTypeRejected = "CONTENT_TYPE_REJECTED"
	ErrCodeBodyTooLarge        = "BODY_TOO_LARGE"
	ErrCodeRendererUnavailable = "RENDERER_UNAVAILABLE"
)

// GovernanceError describes a policy, rate-limit, challenge, or safety block.
type GovernanceError struct {
	Code          string `json:"code"`
	Message       string `json:"message"`
	Host          string `json:"host,omitempty"`
	StatusCode    int    `json:"status_code,omitempty"`
	RetryAfterSec int    `json:"retry_after_sec,omitempty"`
	Err           error  `json:"-"`
}

func (e *GovernanceError) Error() string {
	if e.RetryAfterSec > 0 {
		return fmt.Sprintf("%s (%s): retry after %ds", e.Code, e.Message, e.RetryAfterSec)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *GovernanceError) Unwrap() error { return e.Err }

// IsPlainHTTPBlockError reports whether err represents a plain-HTTP-only block
// (403 challenge/auth block or a plain-HTTP circuit breaker tripped by one) that
// is eligible for automatic escalation to an isolated headless browser.
// Rate limits (429), robots.txt blocks, SSRF blocks, and browser-level circuits
// ALWAYS return false.
func IsPlainHTTPBlockError(err error) bool {
	if err == nil {
		return false
	}
	var ge *GovernanceError
	if errors.As(err, &ge) {
		switch ge.Code {
		case ErrCodeAuthRequired, ErrCodeChallengeBlocked:
			return true
		case ErrCodeCircuitOpen:
			return ge.StatusCode == http.StatusForbidden
		default:
			return false
		}
	}
	return strings.Contains(err.Error(), "upstream HTTP status 403")
}

// AuthProfile configures legitimate connector credentials without storing secrets
// inside connector definitions or logs.
type AuthProfile struct {
	Name           string   `json:"name"`
	AllowedHosts   []string `json:"allowed_hosts,omitempty"`   // exact host or explicit *.example.com
	AllowedDomains []string `json:"allowed_domains,omitempty"` // legacy exact hostname and subdomains
	HeaderName     string   `json:"header_name,omitempty"`
	HeaderPrefix   string   `json:"header_prefix,omitempty"`
	QueryParam     string   `json:"query_param,omitempty"`
	EnvVar         string   `json:"env_var,omitempty"`
	Secret         string   `json:"-"` // Optional in-memory override for tests; never serialized.
}

// Requester executes governed HTTP requests using verified public network rules.
type Requester interface {
	FetchRequest(ctx context.Context, opts acquisition.RequestOptions) (acquisition.Response, error)
	Close()
}

// PageRenderer optionally renders dynamic SPA pages via an external Sidecar.
type PageRenderer interface {
	RenderAndSniff(ctx context.Context, req RenderRequest) (RenderResult, error)
}

type RenderRequest struct {
	URL            string            `json:"url"`
	WaitSelector   string            `json:"wait_selector,omitempty"`
	WaitMS         int               `json:"wait_ms,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	AllowedDomains []string          `json:"allowed_domains,omitempty"`
}

type RenderResult struct {
	FinalURL      string                          `json:"final_url"`
	HTML          string                          `json:"html"`
	NetworkAPIs   []acquisition.NetworkAPICapture `json:"network_apis,omitempty"`
	BlockedReason string                          `json:"blocked_reason,omitempty"`
}

type FetchRequest struct {
	URL            string
	Method         string
	Headers        map[string]string
	Body           string
	AuthProfile    string
	AllowedDomains []string
	Stateless      bool
}
