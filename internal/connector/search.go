package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"gorelay/internal/contract"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorm.io/gorm"
)

type SearchResult struct {
	URL         string `json:"url"`
	Title       string `json:"title"`
	Description string `json:"description,omitempty"`
}

type SearchProvider interface {
	Search(context.Context, string, string, int) ([]SearchResult, error)
}

type braveSearchProvider struct {
	key    string
	client *http.Client
}

func NewBraveSearchProvider(key string) SearchProvider {
	return &braveSearchProvider{
		key: key,
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
}

func (p *braveSearchProvider) Search(ctx context.Context, query, site string, limit int) ([]SearchResult, error) {
	if site != "" {
		query += " site:" + site
	}
	params := url.Values{"q": {query}, "count": {strconv.Itoa(limit)}, "result_filter": {"web"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.search.brave.com/res/v1/web/search?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Subscription-Token", p.key)
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("search provider returned HTTP %d", resp.StatusCode)
	}
	var result struct {
		Web struct {
			Results []SearchResult `json:"results"`
		} `json:"web"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1024*1024)).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode search provider response: %w", err)
	}
	return result.Web.Results, nil
}

type SearchInput struct {
	Query          string `json:"query" jsonschema:"Search terms."`
	Site           string `json:"site,omitempty" jsonschema:"Restrict results to a hostname and its subdomains."`
	Limit          int    `json:"limit,omitempty" jsonschema:"Maximum search results. Defaults to 8, maximum 20."`
	FetchTop       int    `json:"fetch_top,omitempty" jsonschema:"Anonymously fetch this many results. Maximum 5."`
	MaxBytesPerDoc int    `json:"max_bytes_per_doc,omitempty" jsonschema:"Maximum content bytes per document. Defaults to 8192."`
	Refresh        bool   `json:"refresh,omitempty" jsonschema:"Refresh fetched document captures."`
}

type SearchHit struct {
	SearchResult
	Status     string `json:"status,omitempty"`
	Content    string `json:"content,omitempty"`
	CaptureRef string `json:"capture_ref,omitempty"`
}

type SearchOutput struct {
	Hits []SearchHit `json:"hits"`
}

const searchResponseBudget = 64 * 1024

var searchSitePattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)+$`)

func (s *Service) Search(ctx context.Context, in SearchInput) (SearchOutput, error) {
	if err := contract.AuthorizeProfile(ctx, ""); err != nil {
		return SearchOutput{}, err
	}
	if s.Cfg.SearchProvider == nil {
		return SearchOutput{}, fmt.Errorf("search provider is unavailable")
	}
	query := strings.TrimSpace(in.Query)
	site := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(in.Site)), ".")
	if query == "" || utf8.RuneCountInString(query) > 500 || len(strings.Fields(query)) > 70 {
		return SearchOutput{}, fmt.Errorf("query must contain 1–500 characters and at most 70 words")
	}
	if site != "" && (len(site) > 100 || !searchSitePattern.MatchString(site)) {
		return SearchOutput{}, fmt.Errorf("site must be a hostname")
	}
	if in.Limit == 0 {
		in.Limit = 8
	}
	if in.MaxBytesPerDoc == 0 {
		in.MaxBytesPerDoc = 8 * 1024
	}
	if in.Limit < 1 || in.Limit > 20 || in.FetchTop < 0 || in.FetchTop > 5 || in.MaxBytesPerDoc < utf8.UTFMax || in.MaxBytesPerDoc > searchResponseBudget {
		return SearchOutput{}, fmt.Errorf("limit must be 1–20, fetch_top 0–5, and max_bytes_per_doc 4–65536")
	}

	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	results, err := s.Cfg.SearchProvider.Search(ctx, query, site, in.Limit)
	if err != nil {
		return SearchOutput{}, err
	}
	out := SearchOutput{Hits: make([]SearchHit, 0, min(in.Limit, len(results)))}
	seen := make(map[string]bool)
	for _, result := range results {
		target, err := captureURL(result.URL)
		if err != nil || len(target) > 2048 || seen[target] {
			continue
		}
		parsed, _ := url.Parse(target)
		host := strings.TrimSuffix(parsed.Hostname(), ".")
		if site != "" && host != site && !strings.HasSuffix(host, "."+site) {
			continue
		}
		seen[target] = true
		result.URL = target
		result.Title = trimSearchContent(result.Title, 256)
		result.Description = trimSearchContent(result.Description, 512)
		out.Hits = append(out.Hits, SearchHit{SearchResult: result})
		if len(out.Hits) == in.Limit {
			break
		}
	}
	fetched := out.Hits[:min(in.FetchTop, len(out.Hits))]
	var wg sync.WaitGroup
	for i := range fetched {
		wg.Go(func() {
			itemCtx, stop := context.WithTimeout(ctx, 5*time.Second)
			defer stop()
			s.searchFetch(itemCtx, &fetched[i], in.Refresh, in.MaxBytesPerDoc)
		})
	}
	wg.Wait()
	return fitSearchResponse(out), nil
}

func fitSearchResponse(out SearchOutput) SearchOutput {
	remaining := searchResponseBudget - len(`{"hits":[]}`)
	hits := make([]SearchHit, 0, len(out.Hits))
	// Reserve metadata in provider order before assigning any budget to text.
	for _, hit := range out.Hits {
		if hit.Content != "" {
			hit.Content = ""
			hit.Status = "truncated"
		}
		encoded, _ := json.Marshal(hit)
		size := len(encoded)
		if len(hits) > 0 {
			size++ // Comma between array elements.
		}
		if size > remaining {
			break
		}
		hits = append(hits, hit)
		remaining -= size
	}
	for i, hit := range out.Hits[:len(hits)] {
		if hit.Content == "" {
			continue
		}
		// Account for changing the reserved status back to the original ASCII status.
		size := searchContentJSONSize(hit.Content) + len(hit.Status) - len(hits[i].Status)
		if size <= remaining {
			hits[i] = hit
			remaining -= size
			continue
		}
		end := sort.Search(min(len(hit.Content), remaining)+1, func(n int) bool {
			return searchContentJSONSize(trimSearchContent(hit.Content, n)) > remaining
		}) - 1
		hits[i].Content = trimSearchContent(hit.Content, end)
		remaining -= searchContentJSONSize(hits[i].Content)
	}
	return SearchOutput{Hits: hits}
}

func searchContentJSONSize(content string) int {
	if content == "" {
		return 0
	}
	encoded, _ := json.Marshal(content)
	return len(`,"content":`) + len(encoded)
}

func (s *Service) searchFetch(ctx context.Context, hit *SearchHit, refresh bool, maxBytes int) {
	var event pipeline.CaptureEvent
	var err error
	if !refresh {
		event, err = s.Pipeline.FreshCapture(ctx, hit.URL, "", pipeline.HTTPCaptureMode)
	}
	if refresh || errors.Is(err, gorm.ErrRecordNotFound) {
		event, err = s.acquireHTTPCapture(ctx, hit.URL, "", true)
	}
	if err != nil {
		var ge *fetchgov.GovernanceError
		hit.Status = "failed"
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
			hit.Status = "timeout"
		} else if errors.As(err, &ge) {
			if ge.StatusCode == http.StatusForbidden {
				hit.Status = "waf_403"
			} else if ge.Code == fetchgov.ErrCodeChallengeBlocked {
				hit.Status = "captcha"
			}
		}
		return
	}
	body, err := s.Pipeline.ReadCaptureBody(ctx, event)
	if err != nil {
		hit.Status = "failed"
		if ctx.Err() != nil {
			hit.Status = "timeout"
		}
		return
	}
	if fetchgov.IsCaptchaHTML(event.ContentType, pipeline.CaptureText(body, event)) {
		hit.Status = "captcha"
		return
	}
	content, _ := pipeline.RenderCaptureBody(body, event)
	hit.CaptureRef = event.CaptureID
	hit.Content = trimSearchContent(content, maxBytes)
	hit.Status = "ok"
	if len(hit.Content) < len(content) {
		hit.Status = "truncated"
	}
}

func trimSearchContent(s string, size int) string {
	end := min(len(s), size)
	for end > 0 && end < len(s) && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
