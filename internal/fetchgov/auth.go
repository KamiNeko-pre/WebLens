package fetchgov

import (
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"

	"golang.org/x/net/http/httpguts"
	"golang.org/x/net/publicsuffix"
	"gorelay/internal/acquisition"
)

var authProfileIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)

func CanonicalAuthProfileID(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

func normalizeAuthProfile(name string, p AuthProfile) (AuthProfile, error) {
	name = CanonicalAuthProfileID(name)
	if !authProfileIDPattern.MatchString(name) {
		return p, fmt.Errorf("invalid auth profile id")
	}
	p.Name = name
	hosts := p.AllowedHosts
	legacy := len(hosts) == 0
	if legacy {
		hosts = p.AllowedDomains
	}
	if len(hosts) == 0 {
		return p, fmt.Errorf("auth profile %q requires allowed_hosts", name)
	}
	normalized := make([]string, 0, len(hosts))
	for _, rule := range hosts {
		rule = normalizedHostname(strings.TrimSpace(rule))
		suffix := strings.TrimPrefix(rule, "*.")
		wildcard := suffix != rule
		if suffix == "" || strings.ContainsAny(suffix, "/:@* \\?#%[]") || !strings.Contains(suffix, ".") {
			return p, fmt.Errorf("auth profile %q has an invalid allowed_hosts rule", name)
		}
		if _, err := publicsuffix.EffectiveTLDPlusOne(suffix); err != nil {
			return p, fmt.Errorf("auth profile %q requires a host below the public suffix", name)
		}
		if legacy && !wildcard {
			normalized = append(normalized, rule, "*."+rule)
		} else {
			normalized = append(normalized, rule)
		}
	}
	p.AllowedHosts = normalized
	p.HeaderName = strings.TrimSpace(p.HeaderName)
	p.QueryParam = strings.TrimSpace(p.QueryParam)
	if p.HeaderName == "" && p.QueryParam == "" {
		return p, fmt.Errorf("auth profile %q requires header_name or query_param", name)
	}
	if p.HeaderName != "" && !httpguts.ValidHeaderFieldName(p.HeaderName) {
		return p, fmt.Errorf("auth profile %q has an invalid header_name", name)
	}
	return p, nil
}

func normalizedHostname(s string) string {
	return strings.ToLower(strings.TrimSuffix(s, "."))
}

func (p AuthProfile) allowsHost(host string) bool {
	host = normalizedHostname(host)
	for _, rule := range p.AllowedHosts {
		if rule == host || (strings.HasPrefix(rule, "*.") && strings.HasSuffix(host, rule[1:])) {
			return true
		}
	}
	return false
}

func (c *SafeClient) scopedProfile(name string, target *url.URL) (AuthProfile, error) {
	name = CanonicalAuthProfileID(name)
	c.mu.Lock()
	profile, ok := c.profiles[name]
	c.mu.Unlock()
	if !ok {
		return AuthProfile{}, &GovernanceError{Code: ErrCodeAuthRequired, Message: fmt.Sprintf("unknown auth_profile %q", name)}
	}
	host := normalizedHostname(target.Hostname())
	if target.Scheme != "https" || target.User != nil || !profile.allowsHost(host) {
		return AuthProfile{}, &GovernanceError{
			Code: ErrCodeAuthRequired, Host: host,
			Message: fmt.Sprintf("auth_profile %q is not permitted for this HTTPS target", name),
		}
	}
	return profile, nil
}

// ScopedTarget checks a profile before a network request or a cache hit. It
// returns a URL that can be used in cache keys and provenance without credentials.
func (c *SafeClient) ScopedTarget(rawURL, name string) (string, error) {
	if name == "" {
		return rawURL, nil
	}
	target, err := url.Parse(rawURL)
	if err != nil || target.Hostname() == "" {
		return "", &GovernanceError{Code: ErrCodeAuthRequired, Message: "invalid authentication target"}
	}
	profile, err := c.scopedProfile(name, target)
	if err != nil {
		return "", err
	}
	boundary := acquisition.CredentialScope{QueryParam: profile.QueryParam, Secret: profile.secret()}
	return boundary.PublicURL(rawURL), nil
}

func (p AuthProfile) secret() string {
	if p.Secret != "" {
		return p.Secret
	}
	return os.Getenv(p.EnvVar)
}

func (p AuthProfile) apply(opts *acquisition.RequestOptions, target *url.URL) error {
	secret := p.secret()
	if secret == "" {
		return &GovernanceError{Code: ErrCodeAuthRequired, Host: target.Hostname(),
			Message: fmt.Sprintf("auth_profile %q has no secret configured", p.Name)}
	}
	if opts.Headers == nil {
		opts.Headers = make(map[string]string)
	}
	headers := make([]string, 0, len(opts.Headers)+1)
	for name := range opts.Headers {
		headers = append(headers, name)
		if p.HeaderName != "" && strings.EqualFold(name, p.HeaderName) {
			delete(opts.Headers, name)
		}
	}
	if p.HeaderName != "" {
		value := p.HeaderPrefix + secret
		if !httpguts.ValidHeaderFieldValue(value) {
			return &GovernanceError{Code: ErrCodeAuthRequired, Message: fmt.Sprintf("invalid header value for auth_profile %q", p.Name)}
		}
		opts.Headers[p.HeaderName] = value
		headers = append(headers, p.HeaderName)
	}
	if p.QueryParam != "" {
		copyURL := *target
		q := copyURL.Query()
		q.Set(p.QueryParam, secret)
		copyURL.RawQuery = q.Encode()
		opts.URL = copyURL.String()
	}
	opts.Stateless = true
	opts.Credentials = &acquisition.CredentialScope{
		AllowsHost: p.allowsHost, Headers: headers, QueryParam: p.QueryParam, Secret: secret,
	}
	return nil
}
