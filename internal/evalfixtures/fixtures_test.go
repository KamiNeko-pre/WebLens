package evalfixtures

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRecordedFixturesAreAuthenticAndWellFormed(t *testing.T) {
	pages := EtcdReleasesPages()
	if len(pages) != 4 {
		t.Fatalf("expected 4 etcd pages, got %d", len(pages))
	}
	var totalBytes int
	for i, raw := range pages {
		totalBytes += len(raw)
		var items []map[string]any
		if err := json.Unmarshal([]byte(raw), &items); err != nil || len(items) != 10 {
			t.Fatalf("etcd page %d invalid JSON or count: len=%d err=%v", i+1, len(items), err)
		}
	}
	if totalBytes < 500_000 {
		t.Fatalf("expected authentic ~666KB total etcd fixtures, got %d", totalBytes)
	}

	if !strings.Contains(NowcoderInternHTML(), "window.__INITIAL_STATE__=") {
		t.Fatalf("expected window.__INITIAL_STATE__ in Nowcoder fixture")
	}
	for name, raw := range map[string]string{
		"greenhouse":    GreenhouseCloudflareJSON(),
		"lever":         LeverPalantirJSON(),
		"ashby":         AshbyJobsJSON(),
		"hn_algolia":    HNAlgoliaGoJSON(),
		"github_search": GitHubSearchGoJSON(),
	} {
		var tmp any
		if err := json.Unmarshal([]byte(raw), &tmp); err != nil {
			t.Fatalf("vertical fixture %s invalid JSON: %v", name, err)
		}
	}
	docs, queries := RealisticEvidenceCorpus(5000)
	if len(docs) != 5000 || len(queries) != 10 {
		t.Fatalf("unexpected 5k corpus shape: docs=%d queries=%d", len(docs), len(queries))
	}
}
