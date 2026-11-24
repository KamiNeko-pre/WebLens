package evalfixtures

import (
	"encoding/json"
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

// EvidenceRecallQuery pairs a multi-term query over the 5,000-doc corpus with a
// human description for verifying inverted-vs-linear BM25 exact rank equivalence
// and realistic multi-document scoring competition.
type EvidenceRecallQuery struct {
	Query               string
	ExpectedSnapshotRef string
	Description         string
}

// extractRealFixturePassages parses the embedded real recorded fixtures (etcd
// GitHub releases, Ashby/Lever/Greenhouse job boards, GitHub repo search, HN
// Algolia stories, and Nowcoder Chinese SSR listings) into hundreds of distinct
// authentic text passages with zero strings.Repeat padding.
func extractRealFixturePassages() []string {
	var pool []string
	addPassage := func(s string) {
		s = strings.TrimSpace(s)
		if len(s) < 120 {
			return
		}
		if len(s) > 1400 {
			s = s[:1400]
		}
		pool = append(pool, s)
	}

	// 1) Real etcd release note paragraphs across all 4 recorded pages.
	for _, rawPage := range EtcdReleasesPages() {
		var items []struct {
			TagName string `json:"tag_name"`
			Body    string `json:"body"`
		}
		if json.Unmarshal([]byte(rawPage), &items) == nil {
			for _, it := range items {
				for _, sec := range strings.Split(it.Body, "\n\n") {
					sec = strings.TrimSpace(sec)
					if len(sec) >= 120 {
						addPassage(fmt.Sprintf("[etcd %s] %s", it.TagName, sec))
					}
				}
			}
		}
	}

	// 2) Real Ashby job postings plain-text paragraphs.
	var ashby struct {
		Jobs []struct {
			Title            string `json:"title"`
			Department       string `json:"department"`
			Location         string `json:"location"`
			DescriptionPlain string `json:"descriptionPlain"`
		} `json:"jobs"`
	}
	if json.Unmarshal([]byte(AshbyJobsJSON()), &ashby) == nil {
		for _, j := range ashby.Jobs {
			for _, sec := range strings.Split(j.DescriptionPlain, "\n\n") {
				sec = strings.TrimSpace(sec)
				if len(sec) >= 140 {
					addPassage(fmt.Sprintf("[Ashby %s | %s | %s] %s", j.Title, j.Department, j.Location, sec))
				}
			}
		}
	}

	// 3) Real Palantir Lever postings descriptions.
	var lever []struct {
		Text             string `json:"text"`
		DescriptionPlain string `json:"descriptionPlain"`
		Categories       struct {
			Location string `json:"location"`
			Team     string `json:"team"`
		} `json:"categories"`
	}
	if json.Unmarshal([]byte(LeverPalantirJSON()), &lever) == nil {
		for _, j := range lever {
			for _, sec := range strings.Split(j.DescriptionPlain, "\n") {
				sec = strings.TrimSpace(sec)
				if len(sec) >= 120 {
					addPassage(fmt.Sprintf("[Palantir %s | %s | %s] %s", j.Text, j.Categories.Team, j.Categories.Location, sec))
				}
			}
		}
	}

	// 4) Real Cloudflare Greenhouse job metadata summaries.
	var gh struct {
		Jobs []struct {
			ID          int64  `json:"id"`
			Title       string `json:"title"`
			AbsoluteURL string `json:"absolute_url"`
			UpdatedAt   string `json:"updated_at"`
			Location    struct {
				Name string `json:"name"`
			} `json:"location"`
		} `json:"jobs"`
	}
	if json.Unmarshal([]byte(GreenhouseCloudflareJSON()), &gh) == nil {
		var buf strings.Builder
		for i, j := range gh.Jobs {
			fmt.Fprintf(&buf, "Cloudflare Opening #%d: %s (Location: %s, Updated: %s, URL: %s)\n", j.ID, j.Title, j.Location.Name, j.UpdatedAt, j.AbsoluteURL)
			if (i+1)%3 == 0 || i == len(gh.Jobs)-1 {
				addPassage(buf.String())
				buf.Reset()
			}
		}
	}

	// 5) Real GitHub repository search descriptions.
	var ghRepo struct {
		Items []struct {
			FullName    string   `json:"full_name"`
			Description string   `json:"description"`
			Language    string   `json:"language"`
			Stars       int      `json:"stargazers_count"`
			Topics      []string `json:"topics"`
		} `json:"items"`
	}
	if json.Unmarshal([]byte(GitHubSearchGoJSON()), &ghRepo) == nil {
		for _, it := range ghRepo.Items {
			addPassage(fmt.Sprintf("[GitHub %s (%s, %d stars)] %s | Topics: %s",
				it.FullName, it.Language, it.Stars, it.Description, strings.Join(it.Topics, ", ")))
		}
	}

	// 6) Real HN Algolia Go stories grouped in pairs.
	var hn struct {
		Hits []struct {
			ObjectID string `json:"objectID"`
			Title    string `json:"title"`
			Author   string `json:"author"`
			Points   int    `json:"points"`
			URL      string `json:"url"`
		} `json:"hits"`
	}
	if json.Unmarshal([]byte(HNAlgoliaGoJSON()), &hn) == nil {
		var buf strings.Builder
		for i, h := range hn.Hits {
			fmt.Fprintf(&buf, "HN Story #%s by %s (%d pts): %s (%s)\n", h.ObjectID, h.Author, h.Points, h.Title, h.URL)
			if (i+1)%2 == 0 || i == len(hn.Hits)-1 {
				addPassage(buf.String())
				buf.Reset()
			}
		}
	}

	// 7) Real Nowcoder Chinese SSR job items extracted from embedded window.__INITIAL_STATE__.
	ncHTML := NowcoderInternHTML()
	if start := strings.Index(ncHTML, "window.__INITIAL_STATE__="); start >= 0 {
		sub := ncHTML[start+len("window.__INITIAL_STATE__="):]
		if end := strings.Index(sub, "</script>"); end > 0 {
			rawState := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sub[:end]), ";"))
			var state struct {
				Store struct {
					InterCenter struct {
						JobList []struct {
							Data struct {
								JobName         string `json:"jobName"`
								CompanyNameText string `json:"companyNameText"`
								JobCity         string `json:"jobCity"`
								SalaryMin       int    `json:"salaryMin"`
								SalaryMax       int    `json:"salaryMax"`
							} `json:"data"`
						} `json:"jobList"`
					} `json:"interCenter"`
				} `json:"store"`
			}
			if json.Unmarshal([]byte(rawState), &state) == nil {
				jobs := state.Store.InterCenter.JobList
				var buf strings.Builder
				for i, item := range jobs {
					j := item.Data
					fmt.Fprintf(&buf, "牛客实习岗位：%s | 公司：%s | 城市：%s | 日薪：%d-%d\n",
						j.JobName, j.CompanyNameText, j.JobCity, j.SalaryMin, j.SalaryMax)
					if (i+1)%3 == 0 || i == len(jobs)-1 {
						addPassage(buf.String())
						buf.Reset()
					}
				}
			}
		}
	}

	return pool
}

// RealisticEvidenceCorpus deterministically builds `count` 4–8 KiB snapshots
// from real recorded fixture passages (etcd releases, Ashby, Palantir Lever,
// Cloudflare Greenhouse, GitHub, HN Algolia, Nowcoder SSR) with zero
// strings.Repeat padding, plus 10 realistic multi-term benchmark queries over
// genuine competing domain vocabulary for latency, pprof allocation, and
// inverted-vs-linear exact rank equivalence checks.
func RealisticEvidenceCorpus(count int) ([]EvidenceFixtureDoc, []EvidenceRecallQuery) {
	if count <= 0 {
		count = 5000
	}
	passages := extractRealFixturePassages()
	if len(passages) == 0 {
		passages = []string{"Fallback authentic benchmark passage for deterministic lexical indexing."}
	}

	orgs := []string{"etcd-io", "Cloudflare", "Palantir", "Ashby", "Nowcoder", "GitHub", "HackerNews"}
	teams := []string{"Core Runtime", "Distributed Storage", "Product Engineering", "Security", "Search & Retrieval", "Data Platform"}
	cities := []string{"San Francisco", "London", "Shenzhen", "Beijing", "Guangzhou", "Remote"}

	docs := make([]EvidenceFixtureDoc, 0, count)
	var rng uint64 = 0x9e3779b97f4a7c15
	nextRand := func() uint64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return rng
	}

	for i := 0; i < count; i++ {
		org := orgs[i%len(orgs)]
		team := teams[(i*5+1)%len(teams)]
		city := cities[(i*7+3)%len(cities)]
		ref := fmt.Sprintf("ev_5k_%04d", i)
		title := fmt.Sprintf("[%s] %s Snapshot #%04d (%s)", org, team, i, city)

		targetBytes := 4500 + int(nextRand()%3100) // 4.5–7.6 KiB
		var b strings.Builder
		b.Grow(targetBytes + 512)
		fmt.Fprintf(&b, "%s\nSource: %s | Team: %s | Region: %s | BatchID: B-%05d\n\n", title, org, team, city, i)

		used := make(map[int]struct{}, 12)
		for b.Len() < targetBytes && len(used) < len(passages) {
			idx := int(nextRand() % uint64(len(passages)))
			if _, dup := used[idx]; dup {
				continue
			}
			used[idx] = struct{}{}
			b.WriteString(passages[idx])
			b.WriteString("\n\n")
		}
		if i%25 == 0 {
			b.WriteString("<script>window.alert('noise')</script>\u200BNotice: sanitized HTML excerpt.\n")
		}
		body := b.String()
		if len(body) > 7900 {
			body = body[:7900]
		}
		docs = append(docs, EvidenceFixtureDoc{
			SnapshotRef: ref,
			SourceID:    "evidence_corpus_5k",
			SourceURL:   fmt.Sprintf("https://archive.example.org/%s/snapshots/%04d", strings.ToLower(org), i),
			Title:       title,
			Body:        body,
			ByteSize:    len(body),
		})
	}

	// 10 realistic multi-term queries built from genuine competing domain terms
	// across the recorded real-world fixtures (used for BM25 throughput, pprof,
	// and exact inverted-vs-linear ranking equivalence verification).
	queries := []EvidenceRecallQuery{
		{Query: "etcd v3.7.4 CHANGELOG-3.7.md", Description: "etcd release changelog lookup"},
		{Query: "etcd raft lease kubernetes release", Description: "etcd distributed consensus notes"},
		{Query: "Cloudflare security engineer London", Description: "Cloudflare Greenhouse opening search"},
		{Query: "Palantir software engineer distributed", Description: "Palantir Lever engineering role"},
		{Query: "Ashby product engineer hiring analytics", Description: "Ashby engineering posting"},
		{Query: "Ashby design engineer mobile web", Description: "Ashby design engineering role"},
		{Query: "golang Nagle algorithm network", Description: "HN Algolia Go networking thread"},
		{Query: "mcp server golang tool protocol", Description: "GitHub Go MCP repository search"},
		{Query: "牛客 实习 广州 后端", Description: "Nowcoder Chinese internship listing"},
		{Query: "Cloudflare workers distributed storage remote", Description: "Cross-source distributed storage query"},
	}
	return docs, queries
}
