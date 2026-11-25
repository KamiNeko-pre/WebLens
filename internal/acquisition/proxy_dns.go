package acquisition

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"
)

var proxyAliasRange = netip.MustParsePrefix("198.18.0.0/15")

// defaultDirectDoHEndpoints are public IP-literal HTTPS/443 DoH endpoints used
// only when the OS resolver returns synthetic Fake-IPs (RFC 2544 198.18.0.0/15)
// under transparent proxy / TUN environments without an explicit HTTP proxy.
// Using IP literals avoids bootstrap DNS recursion and UDP/53 hijacking while
// preserving full TLS certificate verification and downstream isPublicIP SSRF checks.
var defaultDirectDoHEndpoints = []string{
	"https://223.5.5.5/resolve",
	"https://1.12.12.12/resolve",
	"https://8.8.8.8/resolve",
	"https://1.1.1.1/dns-query",
}

var defaultProxyDoHEndpoints = []string{
	"https://dns.google/resolve",
}

type dohCacheEntry struct {
	ips       []net.IP
	expiresAt time.Time
}

func (f *PublicFetcher) resolveIPs(ctx context.Context, host string) ([]net.IP, error) {
	ips, err := f.lookupIP(ctx, "ip", host)
	if err != nil || !proxyAliases(ips) {
		return ips, err
	}
	// Fake-IP answers (198.18.0.0/15) identify a local TUN/proxy route token, not
	// the origin IP. Resolve real addresses via DoH (through the explicit proxy
	// when configured, or directly to public IP-literal HTTPS/443 DoH endpoints
	// when running under a transparent TUN), then let publicDial validate every
	// returned address against isPublicIP and pin-dial it.
	return f.resolveProxyAliases(ctx, host)
}

func proxyAliases(ips []net.IP) bool {
	if len(ips) == 0 {
		return false
	}
	for _, ip := range ips {
		addr, ok := netip.AddrFromSlice(ip)
		if !ok || !proxyAliasRange.Contains(addr.Unmap()) {
			return false
		}
	}
	return true
}

func (f *PublicFetcher) configuredDoHEndpoints() ([]string, error) {
	if len(f.dohEndpoints) > 0 {
		return f.dohEndpoints, nil
	}
	if raw := strings.TrimSpace(os.Getenv("GORELAY_DOH_ENDPOINTS")); raw != "" {
		var parsed []string
		for _, item := range strings.Split(raw, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			u, err := url.Parse(item)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
				return nil, fmt.Errorf("GORELAY_DOH_ENDPOINTS entry %q must be a public HTTPS URL", item)
			}
			if f.proxyURL == nil {
				ip := net.ParseIP(u.Hostname())
				if ip == nil || !isPublicIP(ip) {
					return nil, fmt.Errorf("direct GORELAY_DOH_ENDPOINTS entry %q must use a public IP literal", item)
				}
			}
			parsed = append(parsed, item)
		}
		if len(parsed) > 0 {
			return parsed, nil
		}
	}
	if f.proxyURL != nil {
		return defaultProxyDoHEndpoints, nil
	}
	return defaultDirectDoHEndpoints, nil
}

func (f *PublicFetcher) cachedDoHIPs(host string) ([]net.IP, bool) {
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dohCache == nil {
		return nil, false
	}
	entry, ok := f.dohCache[host]
	if !ok || now.After(entry.expiresAt) {
		if ok {
			delete(f.dohCache, host)
		}
		return nil, false
	}
	out := make([]net.IP, len(entry.ips))
	copy(out, entry.ips)
	return out, true
}

func (f *PublicFetcher) storeDoHIPs(host string, ips []net.IP, ttl time.Duration) {
	if len(ips) == 0 {
		return
	}
	// Never cache any non-public address; let publicDial reject it immediately.
	for _, ip := range ips {
		if !isPublicIP(ip) {
			return
		}
	}
	if ttl < 15*time.Second {
		ttl = 15 * time.Second
	}
	if ttl > 5*time.Minute {
		ttl = 5 * time.Minute
	}
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dohCache == nil {
		f.dohCache = make(map[string]dohCacheEntry)
	}
	if len(f.dohCache) >= 512 {
		for k, v := range f.dohCache {
			if now.After(v.expiresAt) || len(f.dohCache) >= 512 {
				delete(f.dohCache, k)
				if len(f.dohCache) < 384 {
					break
				}
			}
		}
	}
	cp := make([]net.IP, len(ips))
	copy(cp, ips)
	f.dohCache[host] = dohCacheEntry{ips: cp, expiresAt: now.Add(ttl)}
}

func (f *PublicFetcher) resolveProxyAliases(ctx context.Context, host string) ([]net.IP, error) {
	cacheKey := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if f.proxyURL != nil {
		cacheKey = "proxy:" + cacheKey
	} else {
		cacheKey = "direct:" + cacheKey
	}
	if cached, ok := f.cachedDoHIPs(cacheKey); ok {
		return cached, nil
	}

	endpoints, err := f.configuredDoHEndpoints()
	if err != nil {
		return nil, err
	}

	perAttemptTimeout := f.policy.Timeout
	if perAttemptTimeout <= 0 || perAttemptTimeout > 5*time.Second {
		perAttemptTimeout = 5 * time.Second
	}

	client := f.dohHTTPClient
	var ownedTransport *http.Transport
	if client == nil {
		ownedTransport = &http.Transport{
			DialContext:           f.dial,
			TLSHandshakeTimeout:   perAttemptTimeout,
			ResponseHeaderTimeout: perAttemptTimeout,
		}
		if f.proxyURL != nil {
			ownedTransport.Proxy = http.ProxyURL(f.proxyURL)
		}
		defer ownedTransport.CloseIdleConnections()
		client = &http.Client{
			Transport: ownedTransport,
			Timeout:   perAttemptTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	var lastErr error
	for _, endpoint := range endpoints {
		ips, ttl, err := queryDoHEndpoint(ctx, client, endpoint, host, perAttemptTimeout)
		if err == nil && len(ips) > 0 {
			f.storeDoHIPs(cacheKey, ips, ttl)
			return ips, nil
		}
		if err != nil {
			lastErr = err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	if lastErr != nil {
		return nil, fmt.Errorf("resolve DoH alias for %s: %w", host, lastErr)
	}
	return nil, fmt.Errorf("resolve DoH alias for %s: no addresses returned", host)
}

func queryDoHEndpoint(ctx context.Context, client *http.Client, endpoint, host string, perAttemptTimeout time.Duration) ([]net.IP, time.Duration, error) {
	var ips []net.IP
	minTTL := 60 * time.Second
	var firstErr error
	for _, kind := range []string{"A", "AAAA"} {
		attemptCtx, cancel := context.WithTimeout(ctx, perAttemptTimeout)
		found, ttl, err := queryDoHRecord(attemptCtx, client, endpoint, host, kind)
		cancel()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			// If A already succeeded with valid addresses, don't fail the lookup
			// just because AAAA timed out or is unsupported on this resolver.
			if kind == "AAAA" && len(ips) > 0 {
				continue
			}
			if kind == "A" {
				// Still allow AAAA in case host is IPv6-only.
				continue
			}
		}
		if len(found) > 0 {
			ips = append(ips, found...)
			if ttl > 0 && ttl < minTTL {
				minTTL = ttl
			}
		}
	}
	if len(ips) == 0 {
		if firstErr != nil {
			return nil, 0, firstErr
		}
		return nil, 0, fmt.Errorf("DoH endpoint %s returned no A/AAAA records", endpoint)
	}
	return ips, minTTL, nil
}

func queryDoHRecord(ctx context.Context, client *http.Client, endpoint, host, kind string) ([]net.IP, time.Duration, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, 0, err
	}
	q := u.Query()
	q.Set("name", host)
	q.Set("type", kind)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept", "application/dns-json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, 0, fmt.Errorf("DoH lookup for %s (%s) returned HTTP %d", host, kind, resp.StatusCode)
	}
	var answer struct {
		Status int `json:"Status"`
		Answer []struct {
			Type int    `json:"type"`
			TTL  int    `json:"TTL"`
			Data string `json:"data"`
		} `json:"Answer"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return nil, 0, fmt.Errorf("decode DoH reply for %s: %w", host, err)
	}
	if answer.Status != 0 {
		return nil, 0, fmt.Errorf("DoH lookup for %s returned DNS status %d", host, answer.Status)
	}
	var ips []net.IP
	minTTL := 60 * time.Second
	for _, record := range answer.Answer {
		if record.Type != 1 && record.Type != 28 {
			continue
		}
		ip := net.ParseIP(strings.TrimSpace(record.Data))
		if ip == nil {
			return nil, 0, fmt.Errorf("DoH returned invalid IP for %s", host)
		}
		ips = append(ips, ip)
		if record.TTL > 0 && time.Duration(record.TTL)*time.Second < minTTL {
			minTTL = time.Duration(record.TTL) * time.Second
		}
	}
	return ips, minTTL, nil
}
