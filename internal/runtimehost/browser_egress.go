package runtimehost

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/fetchgov"
)

const (
	defaultBrowserMaxTunnelBytes    int64 = 32 * 1024 * 1024
	defaultBrowserMaxPlainBodyBytes int64 = 16 * 1024 * 1024
)

var errBrowserBodyTooLarge = errors.New("browser egress response exceeded byte cap")

func configuredBrowserMaxTunnelBytes() int64 {
	if raw := strings.TrimSpace(os.Getenv("GORELAY_BROWSER_MAX_TUNNEL_BYTES")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 64*1024 {
			return n
		}
	}
	return defaultBrowserMaxTunnelBytes
}

func runBrowserEgress(ctx context.Context) error {
	fetcher, err := acquisition.NewPublicFetcher(acquisition.Policy{Timeout: 8 * time.Second})
	if err != nil {
		return err
	}
	defer fetcher.Close()
	governor := fetchgov.NewDomainGovernor(10, 20, 5, 30*time.Second)
	handler, cleanup := newBrowserEgressHandler(fetcher, governor, configuredBrowserMaxTunnelBytes(), defaultBrowserMaxPlainBodyBytes)
	defer cleanup()
	return serve(ctx, ":3128", handler)
}

func newBrowserEgressHandler(fetcher *acquisition.PublicFetcher, governor *fetchgov.DomainGovernor, maxTunnelBytes, maxPlainBodyBytes int64) (http.Handler, func()) {
	if maxTunnelBytes <= 0 {
		maxTunnelBytes = defaultBrowserMaxTunnelBytes
	}
	if maxPlainBodyBytes <= 0 {
		maxPlainBodyBytes = defaultBrowserMaxPlainBodyBytes
	}
	transport := &http.Transport{
		DialContext: fetcher.DialPublic, ResponseHeaderTimeout: 8 * time.Second,
		DisableCompression: true, MaxConnsPerHost: 16, IdleConnTimeout: 15 * time.Second,
	}
	plainHTTP := &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.Out.Host = req.In.URL.Host
			req.Out.Header.Del("Forwarded")
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.ContentLength > maxPlainBodyBytes {
				_ = resp.Body.Close()
				return errBrowserBodyTooLarge
			}
			resp.Body = &cappedReadCloser{ReadCloser: resp.Body, remaining: maxPlainBodyBytes}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			egressError(w, err)
		},
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		if r.Method == http.MethodConnect {
			connectBrowserTLS(w, r, fetcher, governor, maxTunnelBytes)
			return
		}
		if r.URL.Scheme != "http" || r.URL.Hostname() == "" || r.URL.User != nil ||
			(r.URL.Port() != "" && r.URL.Port() != "80") || r.Header.Get("Upgrade") != "" {
			http.Error(w, "only public HTTP port 80 and HTTPS CONNECT port 443 are allowed", http.StatusForbidden)
			return
		}
		if governor != nil {
			if err := governor.AllowAndWait(r.Context(), r.URL.Hostname(), 0); err != nil {
				egressError(w, err)
				return
			}
		}
		plainHTTP.ServeHTTP(w, r)
	})
	return handler, transport.CloseIdleConnections
}

type cappedReadCloser struct {
	io.ReadCloser
	remaining int64
}

func (c *cappedReadCloser) Read(p []byte) (int, error) {
	if c.remaining <= 0 {
		return 0, errBrowserBodyTooLarge
	}
	if int64(len(p)) > c.remaining {
		p = p[:c.remaining]
	}
	n, err := c.ReadCloser.Read(p)
	c.remaining -= int64(n)
	return n, err
}

func copyWithSharedByteCap(dst io.Writer, src io.Reader, budget *atomic.Int64, abort func()) {
	buf := make([]byte, 32*1024)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			if budget.Add(-int64(n)) < 0 {
				abort()
				return
			}
			if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
				return
			}
		}
		if readErr != nil {
			return
		}
	}
}

func connectBrowserTLS(w http.ResponseWriter, r *http.Request, fetcher *acquisition.PublicFetcher, governor *fetchgov.DomainGovernor, maxTunnelBytes int64) {
	host, port, err := net.SplitHostPort(r.Host)
	if err != nil || host == "" || port != "443" || strings.ContainsAny(host, "@/\\?#%") ||
		r.URL.User != nil || r.URL.Path != "" || r.URL.Host != r.Host {
		http.Error(w, "CONNECT requires a public host on port 443", http.StatusForbidden)
		return
	}
	if governor != nil {
		if err := governor.AllowAndWait(r.Context(), host, 0); err != nil {
			egressError(w, err)
			return
		}
	}
	upstream, err := fetcher.DialPublic(r.Context(), "tcp", net.JoinHostPort(host, port))
	if err != nil {
		egressError(w, err)
		return
	}
	defer upstream.Close()
	client, buffered, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "CONNECT unavailable", http.StatusInternalServerError)
		return
	}
	defer client.Close()
	if _, err := buffered.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	if err := buffered.Flush(); err != nil {
		return
	}
	abort := func() {
		_ = client.Close()
		_ = upstream.Close()
	}
	stop := context.AfterFunc(r.Context(), abort)
	defer stop()
	var budget atomic.Int64
	budget.Store(maxTunnelBytes)
	done := make(chan struct{})
	go func() {
		copyWithSharedByteCap(upstream, buffered, &budget, abort)
		_ = upstream.Close()
		close(done)
	}()
	copyWithSharedByteCap(client, upstream, &budget, abort)
	_ = client.Close()
	<-done
}

func egressError(w http.ResponseWriter, err error) {
	var target *url.Error
	var ge *fetchgov.GovernanceError
	if errors.Is(err, errBrowserBodyTooLarge) {
		http.Error(w, "upstream response exceeded browser byte cap", http.StatusRequestEntityTooLarge)
	} else if errors.As(err, &ge) && (ge.Code == fetchgov.ErrCodeRateLimited || ge.Code == fetchgov.ErrCodeCircuitOpen) {
		http.Error(w, "host rate limit exceeded", http.StatusTooManyRequests)
	} else if errors.Is(err, acquisition.ErrNotAllowed) {
		http.Error(w, "destination is outside public network policy", http.StatusForbidden)
	} else if errors.As(err, &target) && target.Timeout() {
		http.Error(w, "upstream timed out", http.StatusGatewayTimeout)
	} else {
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
	}
}
