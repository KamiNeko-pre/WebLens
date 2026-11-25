package acquisition

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"golang.org/x/net/publicsuffix"
)

// CredentialScope travels only between the governed requester and its HTTP
// transport. It is never part of a capture or the Lua IPC protocol.
type CredentialScope struct {
	AllowsHost func(string) bool
	Headers    []string
	QueryParam string
	Secret     string
}

func (s *CredentialScope) guardRedirect(req *http.Request, via []*http.Request) error {
	root := credentialDomain(via[0].URL)
	inScope := s.allows(req.URL, root)
	for _, hop := range via {
		inScope = inScope && s.allows(hop.URL, root)
	}
	if inScope {
		if referer := req.Header.Get("Referer"); referer != "" {
			req.Header.Set("Referer", s.PublicURL(referer))
		}
		return nil
	}
	for _, name := range s.Headers {
		req.Header.Del(name)
	}
	for _, name := range []string{"Authorization", "Proxy-Authorization", "Cookie", "Cookie2", "Referer"} {
		req.Header.Del(name)
	}
	if s.QueryParam != "" {
		q := req.URL.Query()
		q.Del(s.QueryParam)
		req.URL.RawQuery = q.Encode()
	}
	if req.Body != nil || s.redact(req.URL.String()) != req.URL.String() {
		return http.ErrUseLastResponse
	}
	return nil
}

func (s *CredentialScope) allows(target *url.URL, root string) bool {
	return target.Scheme == "https" && target.User == nil && s.AllowsHost != nil &&
		s.AllowsHost(target.Hostname()) && credentialDomain(target) == root
}

func credentialDomain(target *url.URL) string {
	host := strings.ToLower(strings.TrimSuffix(target.Hostname(), "."))
	if domain, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
		return domain
	}
	return host
}

func (s *CredentialScope) PublicURL(raw string) string {
	if u, err := url.Parse(raw); err == nil && s.QueryParam != "" {
		q := u.Query()
		if q.Has(s.QueryParam) {
			q.Del(s.QueryParam)
			u.RawQuery = q.Encode()
			raw = u.String()
		}
	}
	return s.redact(raw)
}

func (s *CredentialScope) redact(raw string) string {
	if s.Secret == "" {
		return raw
	}
	return strings.NewReplacer(
		s.Secret, "[redacted]", url.QueryEscape(s.Secret), "[redacted]", url.PathEscape(s.Secret), "[redacted]",
	).Replace(raw)
}

func (s *CredentialScope) ContainsSecret(text string) bool {
	return s.Secret != "" && (strings.Contains(text, s.Secret) ||
		strings.Contains(text, url.QueryEscape(s.Secret)) || strings.Contains(text, url.PathEscape(s.Secret)))
}

func (s *CredentialScope) CleanReceipt(resp *Response) {
	resp.Receipt.URL = s.PublicURL(resp.Receipt.URL)
	resp.Receipt.RequestedURL = s.PublicURL(resp.Receipt.RequestedURL)
	resp.Receipt.Headers = resp.Receipt.DiagnosticHeaders()
	for name, value := range resp.Receipt.Headers {
		resp.Receipt.Headers[name] = s.redact(value)
	}
	resp.Receipt.Cookies = nil
	resp.Receipt.SetCookieNames = nil
	resp.Receipt.SnapshotKey = ""
}

// CleanError retains cancellation and policy error identity for local callers
// while keeping credentials out of the human-facing error string.
func (s *CredentialScope) CleanError(err error) error {
	if err == nil {
		return nil
	}
	message := s.redact(err.Error())
	if message == err.Error() {
		return err
	}
	return &scopedRequestError{message: message, cause: err}
}

type scopedRequestError struct {
	message string
	cause   error
}

func (s *scopedRequestError) Error() string { return s.message }
func (s *scopedRequestError) Is(err error) bool {
	return errors.Is(s.cause, err)
}
