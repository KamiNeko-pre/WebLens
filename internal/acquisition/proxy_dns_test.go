package acquisition

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestDirectDoHResolvesFakeIPCachesAndEnforcesSSRF(t *testing.T) {
	var dohHits atomic.Int32
	var answerIP atomic.Value
	answerIP.Store("93.184.216.34")

	dohServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dohHits.Add(1)
		qType := r.URL.Query().Get("type")
		resp := map[string]any{"Status": 0, "Answer": []map[string]any{}}
		if qType == "A" {
			resp["Answer"] = []map[string]any{
				{"name": r.URL.Query().Get("name"), "type": 1, "TTL": 120, "data": answerIP.Load().(string)},
			}
		}
		w.Header().Set("Content-Type", "application/dns-json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer dohServer.Close()

	f, err := NewPublicFetcher(InspectionPolicy(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.proxyURL = nil
	f.dohEndpoints = []string{dohServer.URL + "/resolve"}
	f.dohHTTPClient = dohServer.Client()
	f.lookupIP = func(context.Context, string, string) ([]net.IP, error) {
		// Simulate transparent TUN Fake-IP (RFC 2544 198.18.0.0/15).
		return []net.IP{net.ParseIP("198.18.2.14")}, nil
	}

	var dialedAddr string
	f.dial = func(_ context.Context, _, addr string) (net.Conn, error) {
		dialedAddr = addr
		c1, c2 := net.Pipe()
		_ = c2.Close()
		return c1, nil
	}

	// 1. Direct IP-DoH resolves real public IP without any proxy configured and pins it.
	conn, err := f.DialPublic(context.Background(), "tcp", "example.org:443")
	if err != nil {
		t.Fatalf("expected direct DoH resolution under Fake-IP to succeed, got %v", err)
	}
	_ = conn.Close()
	if dialedAddr != "93.184.216.34:443" {
		t.Fatalf("expected pinned public IP 93.184.216.34:443, got %q", dialedAddr)
	}
	hitsAfterFirst := dohHits.Load()
	if hitsAfterFirst == 0 {
		t.Fatal("expected DoH endpoint to be queried on Fake-IP")
	}

	// 2. Second lookup hits TTL cache with zero extra DoH HTTP requests.
	conn2, err := f.DialPublic(context.Background(), "tcp", "example.org:443")
	if err != nil {
		t.Fatalf("cached direct DoH dial failed: %v", err)
	}
	_ = conn2.Close()
	if dohHits.Load() != hitsAfterFirst {
		t.Fatalf("expected DoH TTL cache hit (want %d hits, got %d)", hitsAfterFirst, dohHits.Load())
	}

	// 3. If DoH returns a private/loopback/Fake-IP address, publicDial MUST still block it (SSRF invariant).
	for _, bad := range []string{"10.0.0.1", "127.0.0.1", "169.254.169.254", "198.18.5.5"} {
		answerIP.Store(bad)
		dialedAddr = ""
		_, err := f.DialPublic(context.Background(), "tcp", "evil-"+bad+".example:443")
		if !errors.Is(err, ErrNotAllowed) || dialedAddr != "" {
			t.Fatalf("DoH returning non-public IP %s must be blocked without dialing: dialed=%q err=%v", bad, dialedAddr, err)
		}
	}
}

func TestDirectDoHEndpointEnvValidationRejectsNonPublicAndHostnames(t *testing.T) {
	for _, bad := range []string{
		"http://223.5.5.5/resolve",
		"https://127.0.0.1/resolve",
		"https://10.0.0.5/resolve",
		"https://198.18.0.1/resolve",
		"https://dns.example.com/resolve",
	} {
		t.Setenv("GORELAY_DOH_ENDPOINTS", bad)
		f, err := NewPublicFetcher(InspectionPolicy(nil))
		if err != nil {
			t.Fatal(err)
		}
		f.proxyURL = nil
		if _, cfgErr := f.configuredDoHEndpoints(); cfgErr == nil {
			t.Fatalf("expected direct GORELAY_DOH_ENDPOINTS=%q to be rejected", bad)
		}
		f.Close()
	}

	t.Setenv("GORELAY_DOH_ENDPOINTS", "https://223.5.5.5/resolve,https://8.8.8.8/resolve")
	f, err := NewPublicFetcher(InspectionPolicy(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.proxyURL = nil
	eps, cfgErr := f.configuredDoHEndpoints()
	if cfgErr != nil || len(eps) != 2 {
		t.Fatalf("expected valid public IP-literal DoH endpoints, got eps=%v err=%v", eps, cfgErr)
	}
}
