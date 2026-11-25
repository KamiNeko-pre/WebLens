package runtimehost

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/fetchgov"
)

func TestBrowserEgressBlocksNonStandardPortsAndPrivateTargets(t *testing.T) {
	fetcher, err := acquisition.NewPublicFetcher(acquisition.Policy{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer fetcher.Close()
	handler, cleanup := newBrowserEgressHandler(fetcher, fetchgov.NewDomainGovernor(20, 40, 5, 30*time.Second), 1024*1024, 1024)
	defer cleanup()

	cases := []struct {
		name   string
		method string
		target string
		host   string
	}{
		{"connect non-443", http.MethodConnect, "example.com:8443", "example.com:8443"},
		{"connect loopback", http.MethodConnect, "127.0.0.1:443", "127.0.0.1:443"},
		{"connect metadata", http.MethodConnect, "169.254.169.254:443", "169.254.169.254:443"},
		{"connect cgnat", http.MethodConnect, "100.64.0.1:443", "100.64.0.1:443"},
		{"connect nat64", http.MethodConnect, "[64:ff9b::169.254.169.254]:443", "[64:ff9b::169.254.169.254]:443"},
		{"http non-80", http.MethodGet, "http://example.com:8080/", "example.com:8080"},
		{"http loopback", http.MethodGet, "http://127.0.0.1/", "127.0.0.1"},
		{"http metadata", http.MethodGet, "http://169.254.169.254/latest/meta-data/", "169.254.169.254"},
		{"http upgrade", http.MethodGet, "http://example.com/", "example.com"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, nil)
			req.Host = tc.host
			if tc.method == http.MethodConnect {
				req.URL = &url.URL{Host: tc.host}
			}
			if tc.name == "http upgrade" {
				req.Header.Set("Upgrade", "websocket")
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s: status=%d want 403 body=%q", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestBrowserEgressSharedTunnelByteCapAbortsStream(t *testing.T) {
	src := bytes.NewReader(bytes.Repeat([]byte("a"), 256*1024))
	var dst bytes.Buffer
	var budget atomic.Int64
	budget.Store(64 * 1024)
	var aborted atomic.Bool
	copyWithSharedByteCap(&dst, src, &budget, func() { aborted.Store(true) })
	if !aborted.Load() {
		t.Fatal("expected tunnel copy to abort once shared byte cap is exceeded")
	}
	if dst.Len() > 64*1024 {
		t.Fatalf("wrote %d bytes beyond 64 KiB cap", dst.Len())
	}
}

func TestBrowserEgressCappedReadCloserEnforcesPlainBodyCap(t *testing.T) {
	rc := &cappedReadCloser{
		ReadCloser: io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("x"), 4096))),
		remaining:  1024,
	}
	data, err := io.ReadAll(rc)
	if err != errBrowserBodyTooLarge {
		t.Fatalf("expected errBrowserBodyTooLarge, got err=%v len=%d", err, len(data))
	}
	if len(data) != 1024 {
		t.Fatalf("expected exactly 1024 bytes before cap, got %d", len(data))
	}
}
