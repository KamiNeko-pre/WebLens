package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
	"gorelay/internal/probe"
	"gorm.io/gorm"
)

const (
	captureCacheTTL = time.Hour
	maxFocusHits    = 256
)

type FetchPageInput struct {
	URL         string `json:"url,omitempty" jsonschema:"Public HTTP(S) URL. Supply either url or capture_ref."`
	CaptureRef  string `json:"capture_ref,omitempty" jsonschema:"Use with next_offset to continue reading the same capture."`
	Focus       string `json:"focus,omitempty" jsonschema:"Literal text to locate within the cleaned document."`
	Offset      int    `json:"offset,omitempty" jsonschema:"UTF-8 byte offset in the cleaned document."`
	MaxBytes    int    `json:"max_bytes,omitempty" jsonschema:"Max content bytes (default 16384, range 4–65536)."`
	UseBrowser  string `json:"use_browser,omitempty" jsonschema:"auto, never, or always with a configured isolated browser."`
	AuthProfile string `json:"auth_profile,omitempty" jsonschema:"Configured authentication profile; omit for anonymous capture."`
	Refresh     bool   `json:"refresh,omitempty" jsonschema:"Fetch a new capture for this URL."`
}

type FetchPageOutput struct {
	Content        string        `json:"content"`
	Format         string        `json:"format"`
	FinalURL       string        `json:"final_url,omitempty"`
	CaptureRef     string        `json:"capture_ref"`
	ContentSHA256  string        `json:"content_sha256"`
	Cached         bool          `json:"cached"`
	Offset         int           `json:"offset"`
	TotalBytes     int           `json:"total_bytes"`
	FocusHits      int           `json:"focus_hits"`
	FocusMatchMode string        `json:"focus_match_mode,omitempty"`
	FocusWindows   []FocusWindow `json:"focus_windows,omitempty"`
	Truncated      bool          `json:"truncated"`
	NextOffset     int           `json:"next_offset,omitempty"`
	Blocked        bool          `json:"blocked,omitempty"`
	Warnings       []string      `json:"warnings,omitempty"`
}

type FocusWindow struct {
	Offset  int    `json:"offset"`
	Content string `json:"content"`
}

func (s *Service) FetchPage(ctx context.Context, in FetchPageInput) (FetchPageOutput, error) {
	profile := fetchgov.CanonicalAuthProfileID(in.AuthProfile)
	if err := contract.AuthorizeProfile(ctx, profile); err != nil {
		return FetchPageOutput{}, err
	}
	if in.UseBrowser == "always" && (!s.SafeClient.HasIsolatedBrowser() || profile != "") {
		return FetchPageOutput{}, fmt.Errorf("browser rendering requires the configured sidecar and anonymous access")
	}
	if in.UseBrowser != "" && in.UseBrowser != "auto" && in.UseBrowser != "never" && in.UseBrowser != "always" {
		return FetchPageOutput{}, fmt.Errorf("use_browser must be auto, never, or always")
	}
	if (in.URL == "") == (in.CaptureRef == "") || (in.CaptureRef != "" && in.Refresh) {
		return FetchPageOutput{}, fmt.Errorf("provide either url or capture_ref, with refresh available for url")
	}
	if in.Offset < 0 || len(in.Focus) > 1024 {
		return FetchPageOutput{}, fmt.Errorf("offset must be nonnegative and focus must fit 1024 bytes")
	}
	maxBytes := in.MaxBytes
	if maxBytes == 0 {
		maxBytes = 16 * 1024
	}
	if maxBytes < utf8.UTFMax || maxBytes > 64*1024 {
		return FetchPageOutput{}, fmt.Errorf("max_bytes must be between 4 and 65536")
	}

	var event pipeline.CaptureEvent
	var err error
	var warnings []string
	cached := true
	if in.CaptureRef != "" {
		event, err = s.Pipeline.Capture(ctx, profile, in.CaptureRef)
		if _, limited := contract.CallerFromContext(ctx); limited && errors.Is(err, gorm.ErrRecordNotFound) {
			return FetchPageOutput{}, contract.ErrForbidden
		}
	} else {
		target, urlErr := captureURL(in.URL)
		if urlErr != nil {
			return FetchPageOutput{}, urlErr
		}
		target, urlErr = s.SafeClient.ScopedTarget(target, profile)
		if urlErr != nil {
			return FetchPageOutput{}, urlErr
		}
		if in.UseBrowser != "never" && profile == "" && s.SafeClient.HasIsolatedBrowser() {
			if in.UseBrowser == "always" {
				event, cached, err = s.capturePage(ctx, target, "", pipeline.BrowserCaptureMode, in.Refresh)
			} else {
				var fallbackWarn string
				event, cached, fallbackWarn, err = s.capturePageWithFallback(ctx, target, in.Refresh)
				if fallbackWarn != "" {
					warnings = append(warnings, fallbackWarn)
				}
			}
		} else {
			event, cached, err = s.capturePage(ctx, target, profile, pipeline.HTTPCaptureMode, in.Refresh)
		}
	}
	if err != nil {
		return FetchPageOutput{}, err
	}
	if _, err := s.SafeClient.ScopedTarget(event.URL, profile); err != nil {
		return FetchPageOutput{}, err
	}
	body, err := s.Pipeline.ReadCaptureBody(ctx, event)
	if err != nil {
		return FetchPageOutput{}, err
	}
	blocked := false
	if strings.Contains(strings.ToLower(event.ContentType), "html") {
		rawHTML := pipeline.CaptureText(body, event)
		if gateReason, gated := fetchgov.DetectAccessGate(event.URL, event.FinalURL, event.ContentType, rawHTML); gated {
			blocked = true
			warnings = append(warnings, "access gate detected: "+gateReason)
		} else if event.RenderMode == pipeline.HTTPCaptureMode && len(warnings) == 0 {
			if _, spaShell := probe.ExtractDOMSummary(rawHTML); spaShell {
				warnings = append(warnings, "SPA shell detected in static HTML; configure browser-sidecar with use_browser=auto/always to render dynamic content")
			}
		}
	}
	content, format := pipeline.RenderCaptureBody(body, event)
	page, start, focusHits, focusMode, windows, focusErr := selectFocusedContent(content, in.Focus, in.Offset, maxBytes)
	if focusErr != nil {
		return FetchPageOutput{}, focusErr
	}
	end := start + len(page)
	out := FetchPageOutput{
		Content: page, Format: format, FinalURL: event.FinalURL, CaptureRef: event.CaptureID, ContentSHA256: event.ContentSHA256,
		Cached: cached, Offset: start, TotalBytes: len(content), FocusHits: focusHits, FocusMatchMode: focusMode,
		FocusWindows: windows, Truncated: end < len(content),
		Blocked: blocked, Warnings: warnings,
	}
	if end < len(content) {
		out.NextOffset = end
	}
	return out, nil
}

type scoredFocusCandidate struct {
	match []int
	score float64
}

func compileWhitespacePhraseRegex(raw string) *regexp.Regexp {
	parts := strings.Fields(strings.TrimSpace(raw))
	if len(parts) < 2 {
		return nil
	}
	quoted := make([]string, len(parts))
	for i, part := range parts {
		quoted[i] = regexp.QuoteMeta(part)
	}
	re, err := regexp.Compile("(?i)" + strings.Join(quoted, `\s+`))
	if err != nil {
		return nil
	}
	return re
}

func selectFocusedContent(content, rawFocus string, offset, maxBytes int) (page string, start, focusHits int, focusMode string, windows []FocusWindow, err error) {
	if offset > len(content) || (offset < len(content) && !utf8.RuneStart(content[offset])) {
		return "", 0, 0, "", nil, fmt.Errorf("offset must identify a UTF-8 boundary within content")
	}
	start = offset
	width := maxBytes
	if focus := strings.TrimSpace(rawFocus); focus != "" {
		sub := content[offset:]
		var candidates []scoredFocusCandidate
		exact := regexp.MustCompile("(?i)"+regexp.QuoteMeta(focus)).FindAllStringIndex(sub, maxFocusHits)
		if len(exact) > 0 {
			focusMode = "exact"
			focusHits = len(exact)
			candidates = make([]scoredFocusCandidate, 0, len(exact))
			for idx, m := range exact {
				abs := []int{m[0] + offset, m[1] + offset}
				sc := 100.0 + float64(max(0, 10-idx))*0.1
				sc *= tocPenaltyFactor(content, abs[0], maxBytes)
				candidates = append(candidates, scoredFocusCandidate{match: abs, score: sc})
			}
		} else if phraseRe := compileWhitespacePhraseRegex(focus); phraseRe != nil {
			if phraseMatches := phraseRe.FindAllStringIndex(sub, maxFocusHits); len(phraseMatches) > 0 {
				focusMode = "exact_phrase"
				focusHits = len(phraseMatches)
				candidates = make([]scoredFocusCandidate, 0, len(phraseMatches))
				for idx, m := range phraseMatches {
					abs := []int{m[0] + offset, m[1] + offset}
					sc := 95.0 + float64(max(0, 10-idx))*0.1
					sc *= tocPenaltyFactor(content, abs[0], maxBytes)
					candidates = append(candidates, scoredFocusCandidate{match: abs, score: sc})
				}
			}
		}
		if len(candidates) == 0 {
			terms := evidenceMeaningfulTerms(extractFocusTerms(focus))
			if len(terms) >= 2 {
				rawCands, hits := scoreStrictAllTermsEvidenceBlocks(sub, terms, maxBytes)
				if len(rawCands) > 0 {
					focusMode = "all_terms"
					focusHits = hits
					candidates = make([]scoredFocusCandidate, 0, len(rawCands))
					for _, c := range rawCands {
						candidates = append(candidates, scoredFocusCandidate{
							match: []int{c.match[0] + offset, c.match[1] + offset},
							score: c.score,
						})
					}
				}
			}
		}
		if len(candidates) == 0 {
			focusMode = "none"
		} else if len(content) > maxBytes {
			if offset > 0 {
				// Forward paging from a non-zero offset advances monotonically by position.
				sort.SliceStable(candidates, func(i, j int) bool {
					return candidates[i].match[0] < candidates[j].match[0]
				})
			} else {
				sort.SliceStable(candidates, func(i, j int) bool {
					if candidates[i].score != candidates[j].score {
						return candidates[i].score > candidates[j].score
					}
					return candidates[i].match[0] < candidates[j].match[0]
				})
			}
			selected := [][]int{candidates[0].match}
			for _, cand := range candidates[1:] {
				farEnough := true
				for _, prev := range selected {
					if absInt(cand.match[0]-prev[0]) < maxBytes/2 {
						farEnough = false
						break
					}
				}
				if farEnough && cand.match[1]-cand.match[0] <= maxBytes/3 {
					selected = append(selected, cand.match)
					if len(selected) == 3 {
						break
					}
				}
			}
			if maxBytes/len(selected) >= max(utf8.UTFMax, selected[0][1]-selected[0][0]) {
				width = maxBytes / len(selected)
				for _, match := range selected[1:] {
					winOffset := focusWindowStart(content, match, width)
					windows = append(windows, FocusWindow{Offset: winOffset, Content: trimSearchContent(content[winOffset:], width)})
				}
			}
			if offset > 0 || selected[0][1] > width || selected[0][0] > width/2 {
				start = max(offset, focusWindowStart(content, selected[0], width))
			}
		}
	}
	if start > len(content) || (start < len(content) && !utf8.RuneStart(content[start])) {
		return "", 0, 0, "", nil, fmt.Errorf("offset must identify a UTF-8 boundary within content")
	}
	return trimSearchContent(content[start:], width), start, focusHits, focusMode, windows, nil
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// tocPenaltyFactor downweights short bullet/heading/link-list navigation blocks
// so focus prefers real prose sections when a term appears in both TOC and body.
func tocPenaltyFactor(content string, pos, windowBudget int) float64 {
	span := min(len(content), max(256, min(windowBudget, 1024)))
	lo := max(0, pos-span/2)
	hi := min(len(content), pos+span/2)
	for lo < len(content) && !utf8.RuneStart(content[lo]) {
		lo++
	}
	for hi > lo && hi < len(content) && !utf8.RuneStart(content[hi]) {
		hi--
	}
	snippet := content[lo:hi]
	lines := strings.Split(snippet, "\n")
	nonEmpty, navLike, totalRunes := 0, 0, 0
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		nonEmpty++
		rc := utf8.RuneCountInString(line)
		totalRunes += rc
		if strings.HasPrefix(line, "- ") || strings.HasPrefix(line, "* ") || strings.HasPrefix(line, "#") || rc < 32 {
			navLike++
		}
	}
	if nonEmpty >= 3 && float64(navLike)/float64(nonEmpty) >= 0.65 && totalRunes/nonEmpty < 42 {
		return 0.25
	}
	return 1.0
}

func extractFocusTerms(focus string) []string {
	seen := make(map[string]bool)
	var terms []string
	add := func(tok string) {
		tok = strings.ToLower(strings.TrimSpace(tok))
		if tok == "" || seen[tok] {
			return
		}
		if utf8.RuneCountInString(tok) < 2 && !hasCJK(tok) {
			return
		}
		seen[tok] = true
		terms = append(terms, tok)
	}
	for _, field := range strings.Fields(focus) {
		trimmed := strings.Trim(field, ",.;:!?()[]{}\"'`")
		if trimmed == "" {
			continue
		}
		add(trimmed)
		// Also split internal punctuation (e.g. "rate-limit" -> "rate", "limit") when not symbol-heavy like "C++".
		if strings.ContainsAny(trimmed, "-_/|") {
			for _, sub := range strings.FieldsFunc(trimmed, func(r rune) bool {
				return !unicode.IsLetter(r) && !unicode.IsNumber(r)
			}) {
				add(sub)
			}
		}
	}
	return terms
}

func hasCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func scoreMultiTermFocusBlocks(content string, terms []string, maxBytes int) ([]scoredFocusCandidate, int) {
	if len(terms) == 0 || content == "" {
		return nil, 0
	}
	lower := strings.ToLower(content)
	step := max(256, min(maxBytes/2, 1024))
	blockLen := max(512, min(maxBytes, 2048))
	var candidates []scoredFocusCandidate
	totalHits := 0
	for start := 0; start < len(lower); start += step {
		s := start
		for s < len(lower) && !utf8.RuneStart(lower[s]) {
			s++
		}
		e := min(len(lower), s+blockLen)
		for e > s && e < len(lower) && !utf8.RuneStart(lower[e]) {
			e--
		}
		if s >= e {
			break
		}
		chunk := lower[s:e]
		distinct := 0
		tfScore := 0.0
		firstPos := -1
		firstEnd := -1
		for _, term := range terms {
			idx := strings.Index(chunk, term)
			if idx < 0 {
				continue
			}
			distinct++
			count := strings.Count(chunk, term)
			totalHits += count
			tfScore += float64(min(count, 4)) * 10.0
			if firstPos < 0 || idx < firstPos {
				firstPos = idx
				firstEnd = idx + len(term)
			}
		}
		if distinct == 0 {
			continue
		}
		// Map byte offset safely back into original content slice.
		anchorStart := min(len(content), s+firstPos)
		for anchorStart < len(content) && !utf8.RuneStart(content[anchorStart]) {
			anchorStart++
		}
		anchorEnd := min(len(content), s+firstEnd)
		for anchorEnd > anchorStart && anchorEnd < len(content) && !utf8.RuneStart(content[anchorEnd]) {
			anchorEnd--
		}
		score := (float64(distinct)*100.0 + tfScore) * tocPenaltyFactor(content, anchorStart, maxBytes)
		candidates = append(candidates, scoredFocusCandidate{
			match: []int{anchorStart, max(anchorStart, anchorEnd)},
			score: score,
		})
		if e == len(lower) {
			break
		}
	}
	return candidates, totalHits
}

func focusWindowStart(content string, match []int, budget int) int {
	room := max(0, budget-(match[1]-match[0]))
	start := max(0, match[0]-min(budget/3, room))
	for !utf8.RuneStart(content[start]) {
		start++
	}
	return start
}

func captureURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "https" && u.Scheme != "http") {
		return "", fmt.Errorf("url must be a public HTTP(S) URL without user information")
	}
	u.Host = strings.ToLower(u.Host)
	u.Fragment, u.RawFragment = "", ""
	if u.Path == "" {
		u.Path = "/"
	}
	return u.String(), nil
}

func isHTTPBlockEscalatable(err error) bool {
	return fetchgov.IsPlainHTTPBlockError(err)
}

func (s *Service) capturePageWithFallback(ctx context.Context, target string, refresh bool) (pipeline.CaptureEvent, bool, string, error) {
	event, cached, err := s.capturePage(ctx, target, "", pipeline.HTTPCaptureMode, refresh)
	if err != nil {
		if isHTTPBlockEscalatable(err) && ctx.Err() == nil {
			rendered, wasCached, renderErr := s.capturePage(ctx, target, "", pipeline.BrowserCaptureMode, refresh)
			if renderErr == nil {
				return rendered, wasCached, "plain HTTP request was blocked; automatically rendered via isolated browser", nil
			}
			if ctx.Err() != nil {
				return event, cached, "", ctx.Err()
			}
			var rge *fetchgov.GovernanceError
			if errors.As(renderErr, &rge) {
				return event, cached, "", rge
			}
		}
		return event, cached, "", err
	}
	if !strings.Contains(strings.ToLower(event.ContentType), "html") {
		return event, cached, "", nil
	}
	body, err := s.Pipeline.ReadCaptureBody(ctx, event)
	if err != nil {
		return event, cached, "", err
	}
	rawHTML := pipeline.CaptureText(body, event)
	if _, gated := fetchgov.DetectAccessGate(event.URL, event.FinalURL, event.ContentType, rawHTML); gated {
		return event, cached, "", nil
	}
	_, spaShell := probe.ExtractDOMSummary(rawHTML)
	if spaShell {
		rendered, wasCached, renderErr := s.capturePage(ctx, target, "", pipeline.BrowserCaptureMode, refresh)
		if renderErr == nil {
			return rendered, wasCached, "", nil
		}
		if ctx.Err() != nil {
			return event, cached, "", ctx.Err()
		}
		return event, cached, "SPA shell detected but browser rendering failed: " + renderErr.Error(), nil
	}
	return event, cached, "", nil
}

func (s *Service) capturePage(ctx context.Context, target, profile string, mode uint8, refresh bool) (pipeline.CaptureEvent, bool, error) {
	if !refresh {
		event, err := s.Pipeline.FreshCapture(ctx, target, profile, mode)
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return event, true, err
		}
	}
	fetchKey := contract.HashJSON([]any{"fetch", profile, target, mode})
	flight := s.fetchFlights.DoChan(fetchKey, func() (any, error) {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		if mode == pipeline.BrowserCaptureMode {
			rendered, err := s.SafeClient.Render(fetchCtx, fetchgov.RenderRequest{URL: target})
			if err != nil {
				return nil, err
			}
			response := acquisition.Response{Body: rendered.HTML, Receipt: acquisition.Receipt{
				URL: rendered.FinalURL, RequestedURL: target, Status: http.StatusOK,
				Headers: map[string]string{"content-type": "text/html; charset=utf-8"},
			}}
			return s.Pipeline.SaveCapture(fetchCtx, target, profile, mode, captureCacheTTL, response)
		}
		return s.acquireHTTPCapture(fetchCtx, target, profile, false)
	})
	select {
	case <-ctx.Done():
		return pipeline.CaptureEvent{}, false, ctx.Err()
	case result := <-flight:
		if result.Err != nil {
			return pipeline.CaptureEvent{}, false, result.Err
		}
		return result.Val.(pipeline.CaptureEvent), false, nil
	}
}

func (s *Service) acquireHTTPCapture(ctx context.Context, target, profile string, rejectCaptcha bool) (pipeline.CaptureEvent, error) {
	resp, err := s.SafeClient.Fetch(ctx, fetchgov.FetchRequest{URL: target, AuthProfile: profile, Stateless: true})
	if err != nil {
		return pipeline.CaptureEvent{}, err
	}
	if resp.Receipt.Status < http.StatusOK || resp.Receipt.Status >= http.StatusMultipleChoices {
		excerpt := strings.TrimSpace(pipeline.SanitizeText(resp.Body))
		if len(excerpt) > 240 {
			excerpt = excerpt[:240]
		}
		if excerpt != "" {
			return pipeline.CaptureEvent{}, fmt.Errorf("upstream HTTP status %d: %s", resp.Receipt.Status, excerpt)
		}
		return pipeline.CaptureEvent{}, fmt.Errorf("upstream HTTP status %d", resp.Receipt.Status)
	}
	if rejectCaptcha && fetchgov.IsCaptchaHTML(resp.Receipt.Headers["content-type"], resp.Body) {
		return pipeline.CaptureEvent{}, &fetchgov.GovernanceError{Code: fetchgov.ErrCodeChallengeBlocked, Message: "upstream returned a captcha page"}
	}
	return s.Pipeline.SaveCapture(ctx, target, profile, pipeline.HTTPCaptureMode, captureCacheTTL, resp)
}

type CaptureEvidenceInput struct {
	CaptureRefs    []string `json:"capture_refs,omitempty" jsonschema:"Exact capture references from gorelay_fetch or gorelay_run_source."`
	ContentSHA256s []string `json:"content_sha256s,omitempty" jsonschema:"Content hashes to look up across captures."`
	Query          string   `json:"query,omitempty" jsonschema:"Literal substring (or RE2 regex when regex=true) in the archived body."`
	Queries        []string `json:"queries,omitempty" jsonschema:"Optional batch of up to 8 literal/regex queries to verify in a single call (mutually exclusive with query)."`
	Regex          bool     `json:"regex,omitempty" jsonschema:"Use Go RE2 syntax for query/queries."`
	SourceIDs      []string `json:"source_ids,omitempty" jsonschema:"Restrict to these sources."`
	AuthProfile    string   `json:"auth_profile,omitempty" jsonschema:"The profile used for capture; omit for anonymous evidence."`
	Limit          int      `json:"limit,omitempty" jsonschema:"Max hits (default 5, or len(queries) when batched; max 20)."`
}

type CaptureEvidenceHit struct {
	pipeline.CaptureEvent
	MatchedQuery   string `json:"matched_query,omitempty"`
	MatchMode      string `json:"match_mode,omitempty"`
	Snippet        string `json:"snippet"`
	ByteOffset     int    `json:"byte_offset"`
	OffsetEncoding string `json:"byte_offset_encoding,omitempty"`
}

type CaptureEvidenceOutput struct {
	Hits []CaptureEvidenceHit `json:"hits"`
}

var evidenceStopwords = map[string]bool{
	"a": true, "an": true, "the": true, "and": true, "or": true,
	"for": true, "of": true, "in": true, "on": true, "at": true,
	"to": true, "by": true, "is": true, "it": true, "as": true,
	"be": true, "with": true, "from": true, "that": true, "this": true,
	"are": true, "was": true, "were": true, "has": true, "have": true,
	"had": true, "not": true, "but": true,
}

func evidenceMeaningfulTerms(terms []string) []string {
	var out []string
	for _, t := range terms {
		if !evidenceStopwords[t] {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return terms
	}
	return out
}

type compiledEvidenceQuery struct {
	raw           string
	isRegex       bool
	match         *regexp.Regexp
	phraseMatch   *regexp.Regexp
	preferRawHTML bool
}

func compileEvidenceQuery(raw string, isRegex bool) (compiledEvidenceQuery, error) {
	trimmed := strings.TrimSpace(raw)
	if len(raw) > 1024 {
		return compiledEvidenceQuery{}, fmt.Errorf("each query must fit 1024 bytes")
	}
	pattern := raw
	if !isRegex {
		if trimmed != "" {
			pattern = "(?i)" + regexp.QuoteMeta(trimmed)
		} else {
			pattern = ""
		}
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return compiledEvidenceQuery{}, fmt.Errorf("invalid query %q: %w", trimmed, err)
	}
	var phraseRe *regexp.Regexp
	if !isRegex && trimmed != "" {
		phraseRe = compileWhitespacePhraseRegex(trimmed)
	}
	return compiledEvidenceQuery{
		raw:           trimmed,
		isRegex:       isRegex,
		match:         re,
		phraseMatch:   phraseRe,
		preferRawHTML: isRegex || strings.ContainsAny(trimmed, "<>"),
	}, nil
}

func (s *Service) CaptureEvidence(ctx context.Context, in CaptureEvidenceInput) (CaptureEvidenceOutput, error) {
	profile := fetchgov.CanonicalAuthProfileID(in.AuthProfile)
	if err := contract.AuthorizeProfile(ctx, profile); err != nil {
		return CaptureEvidenceOutput{}, err
	}
	if len(in.CaptureRefs) > 0 && len(in.ContentSHA256s) > 0 {
		return CaptureEvidenceOutput{}, fmt.Errorf("provide only one of capture_refs or content_sha256s")
	}
	if strings.TrimSpace(in.Query) != "" && len(in.Queries) > 0 {
		return CaptureEvidenceOutput{}, fmt.Errorf("provide either query or queries, not both")
	}
	if len(in.Queries) > 8 {
		return CaptureEvidenceOutput{}, fmt.Errorf("queries supports at most 8 queries per call")
	}
	var rawQueries []string
	batched := len(in.Queries) > 0
	if batched {
		for _, q := range in.Queries {
			if strings.TrimSpace(q) != "" {
				rawQueries = append(rawQueries, q)
			}
		}
		if len(rawQueries) == 0 {
			return CaptureEvidenceOutput{}, fmt.Errorf("queries must contain at least one non-empty query")
		}
	} else {
		rawQueries = []string{in.Query}
	}
	if len(in.CaptureRefs)+len(in.ContentSHA256s) == 0 && strings.TrimSpace(rawQueries[0]) == "" {
		return CaptureEvidenceOutput{}, fmt.Errorf("provide capture_refs, content_sha256s, query, or queries")
	}
	if len(in.CaptureRefs)+len(in.ContentSHA256s) > 20 || len(in.Query) > 1024 || in.Limit < 0 || in.Limit > 20 {
		return CaptureEvidenceOutput{}, fmt.Errorf("limit inputs to 20 references, 1024 query bytes and 20 hits")
	}
	if in.Limit == 0 {
		in.Limit = max(5, len(rawQueries))
	}
	compiledQueries := make([]compiledEvidenceQuery, 0, len(rawQueries))
	for _, rq := range rawQueries {
		cq, err := compileEvidenceQuery(rq, in.Regex)
		if err != nil {
			return CaptureEvidenceOutput{}, err
		}
		compiledQueries = append(compiledQueries, cq)
	}

	var events []pipeline.CaptureEvent
	var err error
	if len(in.CaptureRefs) > 0 {
		for _, ref := range in.CaptureRefs {
			event, err := s.Pipeline.Capture(ctx, profile, ref)
			if err != nil {
				if _, limited := contract.CallerFromContext(ctx); limited && errors.Is(err, gorm.ErrRecordNotFound) {
					return CaptureEvidenceOutput{}, contract.ErrForbidden
				}
				return CaptureEvidenceOutput{}, err
			}
			if len(in.SourceIDs) == 0 || slices.Contains(in.SourceIDs, event.SourceID) {
				events = append(events, event)
			}
		}
	} else if len(in.ContentSHA256s) > 0 {
		events, err = s.Pipeline.CapturesByDigest(ctx, profile, in.ContentSHA256s, in.SourceIDs, 20)
		if err != nil {
			return CaptureEvidenceOutput{}, err
		}
	} else {
		seenID := make(map[string]bool)
		for _, cq := range compiledQueries {
			literal := cq.raw
			if in.Regex {
				literal, _ = cq.match.LiteralPrefix()
			}
			scanLimit := 4 * in.Limit
			if in.Regex && literal == "" {
				scanLimit = max(64, 16*in.Limit)
			}
			found, serr := s.Pipeline.SearchCaptures(ctx, profile, literal, in.SourceIDs, scanLimit)
			if serr != nil {
				return CaptureEvidenceOutput{}, serr
			}
			for _, ev := range found {
				if !seenID[ev.CaptureID] {
					seenID[ev.CaptureID] = true
					events = append(events, ev)
				}
			}
		}
	}

	out := CaptureEvidenceOutput{Hits: make([]CaptureEvidenceHit, 0, min(in.Limit, len(events)*len(compiledQueries)))}
	type loadedCapture struct {
		event   pipeline.CaptureEvent
		rawBody string
		rawText string
		isHTML  bool
	}
	loaded := make([]loadedCapture, 0, len(events))
	for _, event := range events {
		if _, err := s.SafeClient.ScopedTarget(event.URL, profile); err != nil {
			if len(in.CaptureRefs) != 0 {
				return CaptureEvidenceOutput{}, err
			}
			continue
		}
		rawBody, err := s.Pipeline.ReadCaptureBody(ctx, event)
		if err != nil {
			return CaptureEvidenceOutput{}, err
		}
		loaded = append(loaded, loadedCapture{
			event:   event,
			rawBody: rawBody,
			rawText: pipeline.CaptureText(rawBody, event),
			isHTML:  strings.Contains(strings.ToLower(event.ContentType), "html"),
		})
	}

	perQueryCap := in.Limit
	if batched {
		perQueryCap = max(1, (in.Limit+len(compiledQueries)-1)/len(compiledQueries))
	}
	for _, cq := range compiledQueries {
		queryHits := 0
		for _, capItem := range loaded {
			remaining := min(in.Limit-len(out.Hits), perQueryCap-queryHits)
			if remaining <= 0 {
				break
			}
			searchText, positions, offsetEncoding, matchMode := locateEvidenceMatches(capItem.rawText, capItem.rawBody, capItem.event, capItem.isHTML, cq, remaining)
			for _, pos := range positions {
				start := max(0, pos[0]-140)
				end := min(len(searchText), max(pos[1]+160, pos[0]+320))
				if end-start > 1024 && pos[1] <= start+1024 {
					end = start + 1024
				}
				for start > 0 && !utf8.RuneStart(searchText[start]) {
					start--
				}
				for end < len(searchText) && !utf8.RuneStart(searchText[end]) {
					end++
				}
				hit := CaptureEvidenceHit{
					CaptureEvent:   capItem.event,
					MatchMode:      matchMode,
					Snippet:        searchText[start:end],
					ByteOffset:     start,
					OffsetEncoding: offsetEncoding,
				}
				if batched {
					hit.MatchedQuery = cq.raw
				}
				out.Hits = append(out.Hits, hit)
				queryHits++
				if len(out.Hits) == in.Limit || queryHits >= perQueryCap {
					break
				}
			}
			if len(out.Hits) == in.Limit || queryHits >= perQueryCap {
				break
			}
		}
		if len(out.Hits) == in.Limit {
			break
		}
	}
	return out, nil
}

// locateEvidenceMatches enforces verbatim evidence verification:
//  1. Exact literal or RE2 regex match ("exact" / "regex").
//  2. Whitespace-collapsed exact phrase match ("exact_phrase", preserving exact
//     word order and adjacency across line wraps/HTML whitespace).
//
// It NEVER silently degrades to unordered bag-of-words co-occurrence, preventing
// false-positive citations in unrelated sections of dense technical documents.
func locateEvidenceMatches(rawText, rawBody string, event pipeline.CaptureEvent, isHTML bool, cq compiledEvidenceQuery, maxHits int) (string, [][]int, string, string) {
	if maxHits <= 0 {
		maxHits = 1
	}
	rawEncoding := ""
	if event.CharsetDecode {
		rawEncoding = "utf-8"
	}
	selectDistinct := func(all [][]int) [][]int {
		selected := make([][]int, 0, min(maxHits, len(all)))
		for _, pos := range all {
			if len(selected) > 0 && pos[0]-selected[len(selected)-1][0] < 320 {
				continue
			}
			selected = append(selected, pos)
			if len(selected) == maxHits {
				break
			}
		}
		return selected
	}
	findIn := func(text string) ([][]int, string) {
		if all := cq.match.FindAllStringIndex(text, maxHits*6); len(all) > 0 {
			mode := "exact"
			if cq.isRegex {
				mode = "regex"
			}
			return selectDistinct(all), mode
		}
		if !cq.isRegex && cq.phraseMatch != nil {
			if all := cq.phraseMatch.FindAllStringIndex(text, maxHits*6); len(all) > 0 {
				return selectDistinct(all), "exact_phrase"
			}
		}
		return nil, ""
	}
	if isHTML && !cq.preferRawHTML {
		rendered, _ := pipeline.RenderCaptureBody(rawBody, event)
		if positions, mode := findIn(rendered); len(positions) > 0 {
			return rendered, positions, "rendered-markdown-utf-8", mode
		}
		if positions, mode := findIn(rawText); len(positions) > 0 {
			return rawText, positions, rawEncoding, mode
		}
		return "", nil, "", ""
	}
	if positions, mode := findIn(rawText); len(positions) > 0 {
		return rawText, positions, rawEncoding, mode
	}
	if isHTML {
		rendered, _ := pipeline.RenderCaptureBody(rawBody, event)
		if positions, mode := findIn(rendered); len(positions) > 0 {
			return rendered, positions, "rendered-markdown-utf-8", mode
		}
	}
	return "", nil, "", ""
}

func scoreStrictAllTermsEvidenceBlocks(content string, terms []string, maxBytes int) ([]scoredFocusCandidate, int) {
	if len(terms) < 2 || content == "" {
		return nil, 0
	}
	lower := strings.ToLower(content)
	step := max(256, min(maxBytes/2, 512))
	blockLen := max(512, min(maxBytes, 1024))
	var candidates []scoredFocusCandidate
	totalHits := 0
	for start := 0; start < len(lower); start += step {
		s := start
		for s < len(lower) && !utf8.RuneStart(lower[s]) {
			s++
		}
		e := min(len(lower), s+blockLen)
		for e > s && e < len(lower) && !utf8.RuneStart(lower[e]) {
			e--
		}
		if s >= e {
			break
		}
		chunk := lower[s:e]
		distinct := 0
		tfScore := 0.0
		firstPos := -1
		firstEnd := -1
		for _, term := range terms {
			idx := strings.Index(chunk, term)
			if idx < 0 {
				break
			}
			distinct++
			count := strings.Count(chunk, term)
			totalHits += count
			tfScore += float64(min(count, 4)) * 10.0
			if firstPos < 0 || idx < firstPos {
				firstPos = idx
				firstEnd = idx + len(term)
			}
		}
		if distinct != len(terms) {
			if e == len(lower) {
				break
			}
			continue
		}
		anchorStart := min(len(content), s+firstPos)
		for anchorStart < len(content) && !utf8.RuneStart(content[anchorStart]) {
			anchorStart++
		}
		anchorEnd := min(len(content), s+firstEnd)
		for anchorEnd > anchorStart && anchorEnd < len(content) && !utf8.RuneStart(content[anchorEnd]) {
			anchorEnd--
		}
		score := (float64(distinct)*100.0 + tfScore) * tocPenaltyFactor(content, anchorStart, maxBytes)
		candidates = append(candidates, scoredFocusCandidate{
			match: []int{anchorStart, max(anchorStart, anchorEnd)},
			score: score,
		})
		if e == len(lower) {
			break
		}
	}
	return candidates, totalHits
}
