package evalfixtures

import (
	_ "embed"
)

// Real recorded public API & HTML responses (captured offline for deterministic, fair evaluation).

//go:embed fixtures/etcd_releases_p1.json
var etcdP1 string

//go:embed fixtures/etcd_releases_p2.json
var etcdP2 string

//go:embed fixtures/etcd_releases_p3.json
var etcdP3 string

//go:embed fixtures/etcd_releases_p4.json
var etcdP4 string

//go:embed fixtures/nowcoder_intern_p1.html
var nowcoderInternHTML string

//go:embed fixtures/greenhouse_cloudflare.json
var greenhouseCloudflareJSON string

//go:embed fixtures/lever_palantir.json
var leverPalantirJSON string

//go:embed fixtures/ashby_ashby.json
var ashbyJobsJSON string

//go:embed fixtures/hn_algolia_go.json
var hnAlgoliaGoJSON string

//go:embed fixtures/github_search_go.json
var githubSearchGoJSON string

// EtcdReleasesPages returns 4 real pages (40 releases, ~666 KB) from api.github.com/repos/etcd-io/etcd/releases.
func EtcdReleasesPages() []string {
	return []string{etcdP1, etcdP2, etcdP3, etcdP4}
}

// NowcoderInternHTML returns the authentic 2026-11-24 Nowcoder SSR shell containing window.__INITIAL_STATE__.
func NowcoderInternHTML() string { return nowcoderInternHTML }

// GreenhouseCloudflareJSON returns an authentic sample of Greenhouse public board jobs JSON.
func GreenhouseCloudflareJSON() string { return greenhouseCloudflareJSON }

// LeverPalantirJSON returns an authentic sample of Lever public postings JSON array.
func LeverPalantirJSON() string { return leverPalantirJSON }

// AshbyJobsJSON returns an authentic sample of Ashby job-board JSON.
func AshbyJobsJSON() string { return ashbyJobsJSON }

// HNAlgoliaGoJSON returns the authentic 2026-11-24 HN Algolia Go search response JSON.
func HNAlgoliaGoJSON() string { return hnAlgoliaGoJSON }

// GitHubSearchGoJSON returns the authentic 2026-11-24 GitHub Go MCP repository search JSON.
func GitHubSearchGoJSON() string { return githubSearchGoJSON }
