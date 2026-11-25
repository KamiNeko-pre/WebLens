package contract

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const DefaultExportTicketTTL = 10 * time.Minute

// ExportTicketTTL returns the configured export ticket lifetime from
// GORELAY_EXPORT_TICKET_TTL (clamped between 1m and 24h), defaulting to 10m.
func ExportTicketTTL() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("GORELAY_EXPORT_TICKET_TTL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d >= time.Minute {
			if d > 24*time.Hour {
				return 24 * time.Hour
			}
			return d
		}
	}
	return DefaultExportTicketTTL
}

var (
	ErrInvalidExportTicket = errors.New("invalid or expired export ticket")
	ephemeralTicketKeyOnce sync.Once
	ephemeralTicketKey     []byte
)

type exportTicketClaims struct {
	JobID   uint64  `json:"j"`
	Format  string  `json:"f"`
	ViewSHA string  `json:"v"`
	Exp     int64   `json:"e"`
	Caller  *Caller `json:"c,omitempty"`
}

func exportTicketSigningKey() []byte {
	if raw := strings.TrimSpace(os.Getenv("GORELAY_EXPORT_SIGNING_KEY")); raw != "" {
		sum := sha256.Sum256([]byte("gorelay-export-key-v1:" + raw))
		return sum[:]
	}
	if admin := strings.TrimSpace(os.Getenv("GORELAY_ADMIN_TOKEN")); admin != "" {
		sum := sha256.Sum256([]byte("gorelay-export-ticket-v1:" + admin))
		return sum[:]
	}
	ephemeralTicketKeyOnce.Do(func() {
		ephemeralTicketKey = make([]byte, 32)
		_, _ = rand.Read(ephemeralTicketKey)
	})
	return ephemeralTicketKey
}

func viewDigest(viewEncoded string) string {
	sum := sha256.Sum256([]byte(viewEncoded))
	return hex.EncodeToString(sum[:16])
}

func signExportPayload(payload []byte) string {
	mac := hmac.New(sha256.New, exportTicketSigningKey())
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// IssueExportTicket mints a short-lived HMAC-signed token bound to one exact
// job_id, format, view hash, and caller authorization scope so users can open
// CSV export URLs directly in a browser without embedding Bearer tokens.
func IssueExportTicket(ctx context.Context, jobID uint64, format, viewEncoded string, ttl time.Duration) string {
	if ttl <= 0 {
		ttl = DefaultExportTicketTTL
	}
	claims := exportTicketClaims{
		JobID:   jobID,
		Format:  strings.ToLower(strings.TrimSpace(format)),
		ViewSHA: viewDigest(viewEncoded),
		Exp:     time.Now().UTC().Add(ttl).Unix(),
	}
	if caller, limited := CallerFromContext(ctx); limited {
		cp := Caller{
			ID:              caller.ID,
			AllowedProfiles: append([]string(nil), caller.AllowedProfiles...),
			ReadOnly:        caller.ReadOnly,
		}
		claims.Caller = &cp
	}
	raw, err := json.Marshal(claims)
	if err != nil {
		return ""
	}
	encoded := base64.RawURLEncoding.EncodeToString(raw)
	return encoded + "." + signExportPayload([]byte(encoded))
}

// VerifyExportTicket validates an export ticket against the exact requested
// job_id, format, and view parameter, returning any scoped Caller bound to it.
func VerifyExportTicket(token string, jobID uint64, format, viewEncoded string) (*Caller, error) {
	encoded, sig, ok := strings.Cut(strings.TrimSpace(token), ".")
	if !ok || encoded == "" || sig == "" || len(encoded) > 4096 {
		return nil, ErrInvalidExportTicket
	}
	expected := signExportPayload([]byte(encoded))
	if !hmac.Equal([]byte(sig), []byte(expected)) {
		return nil, ErrInvalidExportTicket
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, ErrInvalidExportTicket
	}
	var claims exportTicketClaims
	if err := json.Unmarshal(raw, &claims); err != nil {
		return nil, ErrInvalidExportTicket
	}
	if time.Now().UTC().Unix() > claims.Exp {
		return nil, ErrInvalidExportTicket
	}
	if claims.JobID != jobID || claims.Format != strings.ToLower(strings.TrimSpace(format)) || claims.ViewSHA != viewDigest(viewEncoded) {
		return nil, ErrInvalidExportTicket
	}
	return claims.Caller, nil
}

// AttachExportTicket appends a signed short-lived ticket query parameter to rawURL.
func AttachExportTicket(ctx context.Context, rawURL string, jobID uint64, format, viewEncoded string, ttl time.Duration) string {
	ticket := IssueExportTicket(ctx, jobID, format, viewEncoded, ttl)
	if ticket == "" {
		return rawURL
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	q := u.Query()
	q.Set("ticket", ticket)
	u.RawQuery = q.Encode()
	return u.String()
}
