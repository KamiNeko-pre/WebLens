package router

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gorelay/internal/acquisition"
	"gorelay/internal/connector"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/testdb"
)

func TestMCPFetchCaptureSurvivesCacheRefresh(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("GORELAY_ADMIN_TOKEN", "")
	t.Setenv("GORELAY_ENV", "test")

	db := testdb.Open(t)
	if err := connector.Migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Migrate(db); err != nil {
		t.Fatal(err)
	}
	const original = `<html><nav>menu-only</nav><main><h1>岗位</h1><p>Go C++ <!-- original --> Internship</p></main></html>`
	const updated = `{"title":"Updated"}`
	var upstreamCalls atomic.Int32
	var robotsStateless atomic.Bool
	flightStarted := make(chan struct{}, 1)
	flightRelease := make(chan struct{})
	const slowURL = "https://board.example.com/slow"
	const scopedURL = "https://board.example.com/account"
	const latinURL = "https://board.example.com/latin"
	const latinResponse = "<main>caf\xe9</main>"
	const fixtureKey = "isolated-capture-fixture-credential"
	cfg := fetchgov.DefaultConfig()
	cfg.RequestsPerSec, cfg.Burst = 100, 100
	cfg.AuthProfiles = map[string]fetchgov.AuthProfile{
		"Company": {AllowedHosts: []string{"board.example.com"}, HeaderName: "X-Api-Key", QueryParam: "access_key", Secret: fixtureKey},
	}
	var scopedRequests atomic.Int32
	cfg.RequesterFactory = func(acquisition.Policy) (fetchgov.Requester, error) {
		return &routerStubRequester{fn: func(ctx context.Context, req acquisition.RequestOptions) (acquisition.Response, error) {
			if strings.HasSuffix(req.URL, "/robots.txt") {
				robotsStateless.Store(req.Stateless)
				return acquisition.Response{Receipt: acquisition.Receipt{Status: 404}}, nil
			}
			if !req.Stateless {
				return acquisition.Response{}, fmt.Errorf("the immediate fetch path must not use shared cookies")
			}
			if req.URL == latinURL {
				result := acquisition.Response{Receipt: acquisition.Receipt{
					URL: req.URL, Status: 200, Headers: map[string]string{"content-type": "text/html; charset=iso-8859-1"},
				}}
				result.SetHTTPBody([]byte(latinResponse))
				return result, nil
			}
			body, contentType := original, "text/html"
			if upstreamCalls.Add(1) == 3 {
				body, contentType = updated, "application/json"
			}
			if req.URL == slowURL {
				select {
				case flightStarted <- struct{}{}:
				default:
				}
				select {
				case <-flightRelease:
				case <-ctx.Done():
					return acquisition.Response{}, ctx.Err()
				}
			}
			if strings.HasPrefix(req.URL, scopedURL) && req.Credentials != nil {
				if req.Headers["X-Api-Key"] != fixtureKey || !strings.Contains(req.URL, "access_key="+fixtureKey) {
					return acquisition.Response{}, fmt.Errorf("authenticated request did not use its configured profile")
				}
				scopedRequests.Add(1)
			}
			return acquisition.Response{
				Body: body,
				Receipt: acquisition.Receipt{
					URL: req.URL, Status: 200, Headers: map[string]string{"content-type": contentType},
				},
			}, nil
		}}, nil
	}
	gov, err := fetchgov.NewSafeClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gov.Close)
	store := pipeline.NewStore(db, t.TempDir())
	svc, err := connector.NewService(db, gov, store, connector.ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(SetupRouter(svc))
	t.Cleanup(ts.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "capture-e2e", Version: "1.0.0"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: ts.URL + "/mcp/v3"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	tools, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tools.Tools) != 6 {
		t.Fatalf("expected six core v3 tools with search disabled, got %d", len(tools.Tools))
	}
	for _, name := range []string{"gorelay_fetch", "gorelay_evidence", "gorelay_probe", "gorelay_deploy", "gorelay_status", "gorelay_run_source"} {
		found := false
		for _, tool := range tools.Tools {
			found = found || tool.Name == name
		}
		if !found {
			t.Fatalf("missing tool %s", name)
		}
	}
	call := func(name string, args map[string]any, out any) {
		t.Helper()
		reply, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		if reply.IsError || len(reply.Content) == 0 {
			t.Fatalf("%s failed: %+v", name, reply)
		}
		body, err := json.Marshal(reply.StructuredContent)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, out); err != nil {
			t.Fatal(err)
		}
	}
	type fetchResult struct {
		Data struct {
			CaptureRef    string `json:"capture_ref"`
			ContentSHA256 string `json:"content_sha256"`
			Content       string `json:"content"`
			Cached        bool   `json:"cached"`
			FocusHits     int    `json:"focus_hits"`
			NextOffset    int    `json:"next_offset"`
		}
	}
	const firstURL = "https://board.example.com/go"
	const secondURL = "https://board.example.com/engineering"
	var first, cacheHit, second, refresh, continued fetchResult
	call("gorelay_fetch", map[string]any{"url": firstURL, "focus": "C++"}, &first)
	wantDigest := fmt.Sprintf("%x", sha256.Sum256([]byte(original)))
	if first.Data.CaptureRef == "" || first.Data.ContentSHA256 != wantDigest ||
		first.Data.FocusHits == 0 || !strings.Contains(first.Data.Content, "C++") || strings.Contains(first.Data.Content, "menu-only") {
		t.Fatalf("unexpected first fetch: %+v", first.Data)
	}
	call("gorelay_fetch", map[string]any{"url": firstURL, "focus": "menu-only", "max_bytes": 7}, &cacheHit)
	if !cacheHit.Data.Cached || cacheHit.Data.CaptureRef != first.Data.CaptureRef || cacheHit.Data.FocusHits != 0 || cacheHit.Data.NextOffset <= 0 {
		t.Fatalf("cached fetch did not apply independent focus/byte budget: %+v", cacheHit.Data)
	}
	call("gorelay_fetch", map[string]any{"url": secondURL}, &second)
	if second.Data.CaptureRef == first.Data.CaptureRef || second.Data.ContentSHA256 != wantDigest {
		t.Fatalf("identical content on separate URLs lost provenance: %+v", second.Data)
	}
	call("gorelay_fetch", map[string]any{"url": firstURL, "refresh": true}, &refresh)
	if refresh.Data.CaptureRef == first.Data.CaptureRef || !json.Valid([]byte(refresh.Data.Content)) {
		t.Fatalf("expected a new JSON capture: %+v", refresh.Data)
	}
	call("gorelay_fetch", map[string]any{"capture_ref": first.Data.CaptureRef, "offset": cacheHit.Data.NextOffset}, &continued)
	if continued.Data.CaptureRef != first.Data.CaptureRef || !strings.Contains(continued.Data.Content, "C++") {
		t.Fatalf("continuation slipped to the newer body: %+v", continued.Data)
	}
	var evidence struct {
		Data struct {
			Hits []struct {
				CaptureRef string `json:"capture_ref"`
				URL        string `json:"url"`
				FinalURL   string `json:"final_url"`
				Snippet    string `json:"snippet"`
			}
		}
	}
	call("gorelay_evidence", map[string]any{"capture_refs": []string{first.Data.CaptureRef, second.Data.CaptureRef}, "query": "C++ <!-- original -->"}, &evidence)
	if len(evidence.Data.Hits) != 2 || evidence.Data.Hits[0].URL != firstURL || evidence.Data.Hits[1].URL != secondURL ||
		!strings.Contains(evidence.Data.Hits[0].Snippet, "C++ <!-- original -->") {
		t.Fatalf("evidence lost raw match or capture provenance: %+v", evidence.Data.Hits)
	}
	if upstreamCalls.Load() != 3 {
		t.Fatalf("expected only three upstream requests, got %d", upstreamCalls.Load())
	}
	if !robotsStateless.Load() {
		t.Fatal("robots lookup shares cookies with connector requests")
	}
	sources, err := svc.ListSources(t.Context(), connector.ListSourcesInput{})
	if err != nil || len(sources.Connectors) != 0 {
		t.Fatalf("fetch modified connector catalog: %+v, %v", sources, err)
	}
	_, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "missing_test_tool"})
	if err == nil {
		t.Fatal("unknown tools must return an MCP error")
	}
	t.Run("cancelled caller leaves shared fetch alive", func(t *testing.T) {
		timed, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		ctx, cancel := context.WithCancel(timed)
		defer cancel()
		firstErr := make(chan error, 1)
		go func() {
			_, err := svc.FetchPage(ctx, connector.FetchPageInput{URL: slowURL})
			firstErr <- err
		}()
		select {
		case <-flightStarted:
		case <-timed.Done():
			t.Fatal("upstream fetch did not start")
		}
		cancel()
		select {
		case err := <-firstErr:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled caller returned %v", err)
			}
		case <-timed.Done():
			t.Fatal("cancelled caller kept waiting for upstream")
		}
		close(flightRelease)
		result, err := svc.FetchPage(timed, connector.FetchPageInput{URL: slowURL})
		if err != nil || result.CaptureRef == "" || upstreamCalls.Load() != 4 {
			t.Fatalf("shared fetch made %d total upstream calls, result=%+v err=%v", upstreamCalls.Load(), result, err)
		}
	})
	t.Run("auth scope partitions cache and evidence", func(t *testing.T) {
		var public, scoped, scopedHit fetchResult
		call("gorelay_fetch", map[string]any{"url": scopedURL}, &public)
		call("gorelay_fetch", map[string]any{"url": scopedURL, "auth_profile": "Company"}, &scoped)
		call("gorelay_fetch", map[string]any{"url": scopedURL, "auth_profile": "company"}, &scopedHit)
		if scoped.Data.CaptureRef == public.Data.CaptureRef || scoped.Data.ContentSHA256 != public.Data.ContentSHA256 ||
			scoped.Data.Cached || !scopedHit.Data.Cached || scopedHit.Data.CaptureRef != scoped.Data.CaptureRef || scopedRequests.Load() != 1 {
			t.Fatalf("auth scope did not get its own cache and capture: public=%+v authenticated=%+v, calls=%d", public.Data, scoped.Data, scopedRequests.Load())
		}
		args := map[string]any{"capture_refs": []string{scoped.Data.CaptureRef}, "query": "C++"}
		anonymous, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "gorelay_evidence", Arguments: args})
		if err != nil || !anonymous.IsError {
			t.Fatal("anonymous evidence lookup could access scoped capture")
		}
		args["auth_profile"] = "company"
		call("gorelay_evidence", args, &evidence)
		if len(evidence.Data.Hits) != 1 || evidence.Data.Hits[0].URL != scopedURL || evidence.Data.Hits[0].FinalURL != scopedURL {
			t.Fatal("authenticated evidence omitted its origin or retained credential URL data")
		}
		var blobs int64
		if err := db.Table("content_blobs").Where("content_sha256 = ?", scoped.Data.ContentSHA256).Count(&blobs).Error; err != nil || blobs != 2 {
			t.Fatalf("expected distinct physical scopes for same content, blobs=%d, err=%v", blobs, err)
		}
	})
	t.Run("charset decoding preserves archived bytes", func(t *testing.T) {
		var fetched fetchResult
		call("gorelay_fetch", map[string]any{"url": latinURL}, &fetched)
		checksum := fmt.Sprintf("%x", sha256.Sum256([]byte(latinResponse)))
		if fetched.Data.ContentSHA256 != checksum || fetched.Data.Content != "café" {
			t.Fatalf("unexpected archived digest or visible text: %+v", fetched.Data)
		}
		event, err := store.Capture(t.Context(), "", fetched.Data.CaptureRef)
		if err != nil {
			t.Fatal(err)
		}
		if raw, err := store.ReadCaptureBody(t.Context(), event); err != nil || raw != latinResponse {
			t.Fatalf("archived content changed, raw=%q err=%v", raw, err)
		}
		call("gorelay_evidence", map[string]any{"capture_refs": []string{fetched.Data.CaptureRef}, "query": "café"}, &evidence)
		if len(evidence.Data.Hits) != 1 || !strings.Contains(evidence.Data.Hits[0].Snippet, "café") {
			t.Fatalf("failed to match decoded text: %+v", evidence.Data.Hits)
		}
	})
}
