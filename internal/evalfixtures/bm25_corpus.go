package evalfixtures

import (
	"fmt"
	"strings"
)

// EvidenceFixtureDoc represents one realistic snapshot document (title + excerpt)
// used to benchmark GoRelay's BM25 lexical evidence retriever at production scale.
type EvidenceFixtureDoc struct {
	SnapshotRef string
	SourceID    string
	SourceURL   string
	Title       string
	Body        string
	ByteSize    int
}

// EvidenceRecallQuery pairs an independent multi-term query with the exact planted
// target document reference in the corpus to evaluate discriminative Recall@5.
type EvidenceRecallQuery struct {
	Query               string
	ExpectedSnapshotRef string
	Description         string
}

// RealisticEvidenceCorpus deterministically generates `count` realistic 4-8 KiB
// snapshots blending GitHub release changelog sections, vertical job postings
// (Nowcoder / Greenhouse / Lever / Ashby), and systems telemetry notes, plus 10
// independent multi-term labeled queries targeting sparse planted documents.
func RealisticEvidenceCorpus(count int) ([]EvidenceFixtureDoc, []EvidenceRecallQuery) {
	if count <= 0 {
		count = 5000
	}

	roles := []string{
		"Backend Go Infrastructure Intern",
		"Distributed Systems Platform Engineer",
		"AI Agent Runtime Intern",
		"Search & Retrieval Ranking Engineer",
		"Cloud Storage & Outbox SRE",
		"Runtime Security & Sandbox Engineer",
		"Data Pipeline & CDC Engineer",
		"Enterprise ATS Connector Engineer",
	}
	cities := []string{"Shenzhen", "Beijing", "Hangzhou", "Shanghai", "Guangzhou", "Remote"}
	stacks := []string{
		"Golang, MySQL 8.4, Redis Streams, gRPC, Docker Compose",
		"gopher-lua, SafeClient, CIDR pinning, robots.txt, Token Bucket",
		"BM25 inverted index, UTF-8 sanitization, Gzip SHA-256 archival",
		"Singleflight deduplication, CAS fencing, XAUTOCLAIM recovery",
		"Streamable HTTP MCP, JSON Schema Draft, Discovery parameters",
	}
	orgs := []string{"Nowcoder", "Greenhouse", "Lever", "Ashby", "etcd-io", "CNCF", "Algolia", "Cloudflare"}

	basePad := strings.Repeat(
		"Production telemetry note: incremental cursor persistence runs inside an atomic database transaction paired with append-only outbox relay so worker failover never drops acknowledged pages or leaks unverified host addresses across downstream pipelines. ",
		18,
	) // ~4.2 KiB base

	planted := map[int]struct {
		query string
		terms string
		desc  string
	}{
		137:  {query: "xautoclaim zombie lease fencing token conflict", terms: "XAUTOCLAIM stale consumer takeover fencing token CAS rejection recovery verification.", desc: "Worker crash lease takeover fencing"},
		619:  {query: "balanced brace nowcoder interCenter jobList extraction", terms: "Balanced brace SSR extractor parses nowcoder interCenter jobList structured openings cleanly.", desc: "Nowcoder SSR embedded JSON extraction"},
		1283: {query: "authprofile domain scoped secret minus child lua sandbox", terms: "AuthProfile credentials remain strictly domain scoped outside -child Lua VM isolation boundary.", desc: "Domain-scoped credential isolation"},
		1847: {query: "discovery parameterized dedup key hit isolation csv", terms: "Parameterized discovery dedup key isolates overlapping keyword result sets and job CSV exports.", desc: "Parameterized discovery isolation"},
		2311: {query: "silent schema drift threshold rollback intact v1 rows", terms: "Silent schema drift gate detects partial selector drop and preserves intact v1 rows via rollback.", desc: "Silent drift gate rollback"},
		2897: {query: "multi response evidence sha256 gzip archive integrity", terms: "Multi-response batch pins exact row evidence URL and verifies decompressed gzip SHA-256 checksum.", desc: "Multi-page gzip SHA-256 provenance"},
		3407: {query: "singleflight coalescing concurrent 200 force refresh burst", terms: "Singleflight coalescing collapses 200 concurrent force_refresh invocations to one upstream request.", desc: "Singleflight 200-way coalescing"},
		3919: {query: "public fetcher cidr pinning loopback metadata ssrf guard", terms: "PublicFetcher CIDR pinning blocks 169.254.169.254 metadata and loopback SSRF probes at dial time.", desc: "SSRF DNS/CIDR dial guard"},
		4421: {query: "legal empty discovery result zero rows gate exemption", terms: "Legal zero-row discovery query passes contract validation when parameterized query yields no match.", desc: "Legal empty discovery handling"},
		4903: {query: "async event batching 40ms flush outbox relay throughput", terms: "TaskEvent 40ms async batching pairs with MySQL Outbox publisher drain for sustained throughput.", desc: "40ms async TaskEvent batching"},
	}

	docs := make([]EvidenceFixtureDoc, 0, count)
	queries := make([]EvidenceRecallQuery, 0, len(planted))

	for i := 0; i < count; i++ {
		org := orgs[i%len(orgs)]
		role := roles[(i*3+1)%len(roles)]
		city := cities[(i*7+2)%len(cities)]
		stack := stacks[(i*5+4)%len(stacks)]
		ref := fmt.Sprintf("ev_5k_%04d", i)
		title := fmt.Sprintf("[%s] %s - %s (#%04d)", org, role, city, i)

		extraLen := (i * 97) % 3200
		var b strings.Builder
		b.Grow(4600 + extraLen)
		b.WriteString(title)
		b.WriteString("\nOrganization: ")
		b.WriteString(org)
		b.WriteString(" | Location: ")
		b.WriteString(city)
		b.WriteString(" | Stack: ")
		b.WriteString(stack)
		b.WriteString("\nCompensation: ")
		b.WriteString(fmt.Sprintf("%dk-%dk CNY / year | Track ID: JOB-%05d\n", 18+(i%15), 32+(i%20), i))
		if p, ok := planted[i]; ok {
			b.WriteString("Focus Anchor: ")
			b.WriteString(p.terms)
			b.WriteByte('\n')
			queries = append(queries, EvidenceRecallQuery{
				Query:               p.query,
				ExpectedSnapshotRef: ref,
				Description:         p.desc,
			})
		}
		if i%25 == 0 {
			// Periodically mix harmless tag/control noise that SanitizeText must clean cleanly.
			b.WriteString("<script>window.alert('noise')</script>\u200BNotice: safe sanitized segment.\n")
		}
		b.WriteString(basePad)
		if extraLen > 0 {
			for b.Len() < 4300+extraLen {
				b.WriteString(fmt.Sprintf("Segment %d.%d: %s archived verification log line. ", i, b.Len(), org))
			}
		}
		body := b.String()
		if len(body) > 7900 {
			body = body[:7900]
		}
		docs = append(docs, EvidenceFixtureDoc{
			SnapshotRef: ref,
			SourceID:    "evidence_corpus_5k",
			SourceURL:   fmt.Sprintf("https://boards.example.org/%s/openings/%04d", strings.ToLower(org), i),
			Title:       title,
			Body:        body,
			ByteSize:    len(body),
		})
	}
	return docs, queries
}
