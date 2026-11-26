package probe

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/PuerkitoBio/goquery"
	"golang.org/x/net/publicsuffix"
	"gorelay/internal/contract"
)

const (
	maxSiteLinks       = 24
	maxSummaryFields   = 80
	maxSampleRowFields = 32
)

type scoredSiteLink struct {
	link  SiteLink
	score int
	order int
}

func discoverSiteLinks(body, pageURL, query string) []SiteLink {
	base, err := url.Parse(pageURL)
	if err != nil || base.Hostname() == "" {
		return nil
	}
	site, err := publicsuffix.EffectiveTLDPlusOne(strings.ToLower(base.Hostname()))
	if err != nil {
		site = strings.ToLower(base.Hostname())
	}
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
	if err != nil {
		return nil
	}
	query = strings.ToLower(strings.TrimSpace(query))
	queryTerms := strings.Fields(query)
	seen := make(map[string]bool)
	var candidates []scoredSiteLink
	order := 0
	doc.Find("a[href]").Each(func(_ int, a *goquery.Selection) {
		href, _ := a.Attr("href")
		target, err := base.Parse(strings.TrimSpace(href))
		if err != nil || (target.Scheme != "https" && target.Scheme != "http") || target.User != nil {
			return
		}
		host := strings.ToLower(target.Hostname())
		if host != site && !strings.HasSuffix(host, "."+site) {
			return
		}
		if host == strings.ToLower(base.Hostname()) && target.Path == base.Path && target.RawQuery == base.RawQuery {
			return
		}
		target.Fragment, target.RawFragment = "", ""
		address := target.String()
		label := strings.Join(strings.Fields(a.Text()), " ")
		if len(address) > 512 || seen[address] {
			return
		}
		haystack := strings.ToLower(label + " " + address)
		if query != "" && !strings.Contains(haystack, query) {
			if len(queryTerms) <= 1 {
				return
			}
			for _, term := range queryTerms {
				if !strings.Contains(haystack, term) {
					return
				}
			}
		}
		seen[address] = true
		score := scoreLinkStructure(a, target, label)
		candidates = append(candidates, scoredSiteLink{
			link:  SiteLink{URL: address, Label: truncateRunes(label, 100)},
			score: score,
			order: order,
		})
		order++
	})
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		return candidates[i].order < candidates[j].order
	})
	if len(candidates) > maxSiteLinks {
		candidates = candidates[:maxSiteLinks]
	}
	links := make([]SiteLink, 0, len(candidates))
	for _, c := range candidates {
		links = append(links, c.link)
	}
	return links
}

func scoreLinkStructure(a *goquery.Selection, target *url.URL, label string) int {
	score := 0
	if a.ParentsFiltered("main, article, [role='main']").Length() > 0 {
		score += 20
	}
	if a.ParentsFiltered("header, nav, footer").Length() > 0 {
		score -= 15
	}
	segs := 0
	for _, seg := range strings.Split(strings.Trim(target.Path, "/"), "/") {
		if seg != "" {
			segs++
		}
	}
	if segs >= 2 {
		score += 10
	} else if segs == 1 {
		score += 4
	}
	if utf8.RuneCountInString(label) >= 2 {
		score += 5
	}
	return score
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes])
}

// UnwrapBrowserJSON extracts raw JSON when a headless browser renders an
// application/json endpoint inside a minimal <html><body><pre>{...}</pre></body></html> shell.
func UnwrapBrowserJSON(rawHTML string) (string, bool) {
	trimmed := strings.TrimSpace(rawHTML)
	if trimmed == "" {
		return "", false
	}
	if json.Valid([]byte(trimmed)) {
		return trimmed, true
	}
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(trimmed))
	if err != nil {
		return "", false
	}
	body := doc.Find("body")
	if body.Length() != 1 {
		return "", false
	}
	pres := body.Find("pre")
	if pres.Length() != 1 {
		return "", false
	}
	bodyClone := body.Clone()
	bodyClone.Find("pre, script, style, div.json-formatter-container").Remove()
	if strings.TrimSpace(bodyClone.Text()) != "" {
		return "", false
	}
	candidate := strings.TrimSpace(pres.First().Text())
	if len(candidate) < 2 || (candidate[0] != '{' && candidate[0] != '[') {
		return "", false
	}
	if !json.Valid([]byte(candidate)) {
		return "", false
	}
	return candidate, true
}

// SummarizeJSON inspects JSON structure and infers record array path, scalar fields, and pagination hints.
func SummarizeJSON(raw []byte) (*JSONSummary, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, err
	}
	sum := &JSONSummary{}
	switch root := val.(type) {
	case []any:
		sum.RootType = "array"
		sum.ItemsPath = ""
		sum.ItemCount = len(root)
		// Handle tuple-root JSON arrays like [metadata_obj, [row_objs...]] (e.g. statistical open-data APIs).
		if len(root) >= 2 && len(root) <= 4 {
			bestIdx := -1
			var bestSub []any
			var metaObj map[string]any
			for idx, elem := range root {
				switch v := elem.(type) {
				case []any:
					if len(v) > len(bestSub) && firstObjectRow(v) != nil {
						bestIdx = idx
						bestSub = v
					}
				case map[string]any:
					if metaObj == nil {
						metaObj = v
					}
				}
			}
			if bestIdx >= 0 && bestSub != nil {
				sum.ItemsPath = fmt.Sprintf("/%d", bestIdx)
				sum.ItemCount = len(bestSub)
				if metaObj != nil {
					sum.PaginationHint = detectPaginationHint(metaObj)
				}
				if first := firstObjectRow(bestSub); first != nil {
					sum.Fields, sum.SampleRow, sum.TotalFields = summarizeObject(first)
				}
				return sum, nil
			}
		}
		if first := firstObjectRow(root); first != nil {
			sum.Fields, sum.SampleRow, sum.TotalFields = summarizeObject(first)
		}
		return sum, nil
	case map[string]any:
		sum.RootType = "object"
		sum.PaginationHint = detectPaginationHint(root)
		path, arr := findBestObjectArray(root, "")
		if arr != nil {
			sum.ItemsPath = path
			sum.ItemCount = len(arr)
			if first := firstObjectRow(arr); first != nil {
				sum.Fields, sum.SampleRow, sum.TotalFields = summarizeObject(first)
			}
			return sum, nil
		}
		sum.Fields, sum.SampleRow, sum.TotalFields = summarizeObject(root)
		return sum, nil
	default:
		sum.RootType = fmt.Sprintf("%T", val)
		return sum, nil
	}
}

func findBestObjectArray(node map[string]any, prefix string) (string, []any) {
	keys := make([]string, 0, len(node))
	for k := range node {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var bestPath string
	var bestArr []any
	for _, k := range keys {
		p := prefix + "/" + escapePointer(k)
		switch v := node[k].(type) {
		case []any:
			if len(v) > len(bestArr) && firstObjectRow(v) != nil {
				bestPath, bestArr = p, v
			}
		case map[string]any:
			if subPath, subArr := findBestObjectArray(v, p); len(subArr) > len(bestArr) {
				bestPath, bestArr = subPath, subArr
			}
		}
	}
	return bestPath, bestArr
}

func firstObjectRow(arr []any) map[string]any {
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			return m
		}
	}
	return nil
}

// summarizeObject separates domain-agnostic schema inventory (up to 80 keys)
// from compact sample values (up to 24 high-signal scalars) so wide JSON rows
// never lose informative fields to alphabetical truncation.
func summarizeObject(obj map[string]any) (map[string]string, map[string]any, int) {
	total := len(obj)
	fields := make(map[string]string, minInt(total, maxSummaryFields))
	sample := make(map[string]any, minInt(total, maxSampleRowFields))

	var tier0, tier1, tier2 []string
	for k, v := range obj {
		switch valueTier(v) {
		case 0:
			tier0 = append(tier0, k)
		case 1:
			tier1 = append(tier1, k)
		default:
			tier2 = append(tier2, k)
		}
	}
	sort.Strings(tier0)
	sort.Strings(tier1)
	sort.Strings(tier2)

	ordered := make([]string, 0, total)
	ordered = append(ordered, tier0...)
	ordered = append(ordered, tier1...)
	ordered = append(ordered, tier2...)

	fieldLimit := minInt(len(ordered), maxSummaryFields)
	for _, k := range ordered[:fieldLimit] {
		fields[k] = inferScalarKind(obj[k])
	}

	addSampleScalar := func(key string, v any) {
		if len(sample) >= maxSampleRowFields {
			return
		}
		switch s := v.(type) {
		case string:
			if strings.TrimSpace(s) == "" {
				return
			}
			if utf8.RuneCountInString(s) > 160 {
				sample[key] = truncateRunes(s, 160) + "..."
			} else {
				sample[key] = s
			}
		case bool, json.Number, float64, int, int64:
			sample[key] = v
		}
	}

	for _, k := range ordered {
		addSampleScalar(k, obj[k])
	}

	// Expand nested objects and first object elements of arrays up to depth 2
	// using RFC 6901 JSON Pointer paths (e.g. "/pricing/prompt", "/vulnerabilities/0/first_patched_version")
	// so callers can author http_api field_mapping without a second raw fetch.
	var walkNested func(val any, ptrPrefix string, depth int)
	walkNested = func(val any, ptrPrefix string, depth int) {
		if depth > 2 || len(fields) >= maxSummaryFields {
			return
		}
		switch node := val.(type) {
		case map[string]any:
			subKeys := make([]string, 0, len(node))
			for sk := range node {
				subKeys = append(subKeys, sk)
			}
			sort.Strings(subKeys)
			for _, sk := range subKeys {
				if len(fields) >= maxSummaryFields {
					break
				}
				subPtr := ptrPrefix + "/" + escapePointer(sk)
				sv := node[sk]
				kind := inferScalarKind(sv)
				if kind == "object" || kind == "array" {
					if depth < 2 {
						walkNested(sv, subPtr, depth+1)
					} else {
						fields[subPtr] = kind
					}
				} else {
					fields[subPtr] = kind
					addSampleScalar(subPtr, sv)
				}
			}
		case []any:
			if first := firstObjectRow(node); first != nil {
				walkNested(first, ptrPrefix+"/0", depth+1)
			}
		}
	}
	for _, k := range ordered {
		if len(fields) >= maxSummaryFields {
			break
		}
		switch obj[k].(type) {
		case map[string]any, []any:
			walkNested(obj[k], "/"+escapePointer(k), 1)
		}
	}
	return fields, sample, total
}

func valueTier(v any) int {
	if v == nil {
		return 2
	}
	switch s := v.(type) {
	case string:
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			return 1
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
			if strings.HasSuffix(lower, ".png") || strings.HasSuffix(lower, ".jpg") ||
				strings.HasSuffix(lower, ".jpeg") || strings.HasSuffix(lower, ".webp") ||
				strings.HasSuffix(lower, ".svg") || strings.HasSuffix(lower, ".gif") {
				return 1
			}
		}
		return 0
	case bool, json.Number, float64, int, int64:
		return 0
	default:
		if contract.FieldMatches(v, "string_array") {
			if arr, ok := v.([]any); ok && len(arr) > 0 {
				return 0
			}
		}
		return 1
	}
}

func inferScalarKind(v any) string {
	switch {
	case contract.FieldMatches(v, "integer"):
		return "integer"
	case contract.FieldMatches(v, "number"):
		return "number"
	case contract.FieldMatches(v, "boolean"):
		return "boolean"
	case contract.FieldMatches(v, "string_array"):
		return "string_array"
	case v == nil:
		return "null"
	default:
		if _, ok := v.(map[string]any); ok {
			return "object"
		}
		if _, ok := v.([]any); ok {
			return "array"
		}
		return "string"
	}
}

func detectPaginationHint(root map[string]any) string {
	hints := []string{}
	candidates := []string{"next_cursor", "nextCursor", "cursor", "next_page", "nextPage", "page", "total_pages", "totalPage", "has_more", "next"}
	for _, key := range candidates {
		if _, ok := root[key]; ok {
			hints = append(hints, key)
		}
	}
	if len(hints) == 0 {
		if meta, ok := root["meta"].(map[string]any); ok {
			for _, key := range candidates {
				if _, exists := meta[key]; exists {
					hints = append(hints, "meta."+key)
				}
			}
		}
		if pag, ok := root["pagination"].(map[string]any); ok {
			for _, key := range candidates {
				if _, exists := pag[key]; exists {
					hints = append(hints, "pagination."+key)
				}
			}
		}
	}
	return strings.Join(hints, ", ")
}

func escapePointer(s string) string {
	s = strings.ReplaceAll(s, "~", "~0")
	return strings.ReplaceAll(s, "/", "~1")
}

// ExtractEmbeddedJSON finds inline JSON payloads embedded inside static HTML (<script type="application/json">, __NEXT_DATA__, JSON-LD)
// as well as SSR window assignments like window.__INITIAL_STATE__=, window.__NUXT__=, and window.__PRELOADED_STATE__=.
func ExtractEmbeddedJSON(rawHTML string, pageURL string) []CandidateAPI {
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(rawHTML))
	if err != nil {
		return nil
	}
	var out []CandidateAPI
	appendCandidate := func(source, rawJSON string) {
		if len(out) >= 4 || len(rawJSON) < 2 || len(rawJSON) > 1<<20 {
			return
		}
		sum, jErr := SummarizeJSON([]byte(rawJSON))
		if jErr != nil || (len(sum.Fields) == 0 && sum.ItemCount == 0) {
			return
		}
		out = append(out, CandidateAPI{
			Source:         source,
			Method:         "GET",
			URL:            pageURL,
			ContentType:    "application/json",
			ItemsPath:      sum.ItemsPath,
			ItemCount:      sum.ItemCount,
			TotalFields:    sum.TotalFields,
			PaginationHint: sum.PaginationHint,
			SampleFields:   sum.Fields,
			SampleRow:      sum.SampleRow,
		})
	}

	doc.Find(`script#__NEXT_DATA__, script[type="application/json"], script[type="application/ld+json"]`).Each(func(_ int, s *goquery.Selection) {
		if len(out) >= 4 {
			return
		}
		id, _ := s.Attr("id")
		source := "embedded_json"
		if id != "" {
			source = "embedded_json:#" + id
		}
		appendCandidate(source, strings.TrimSpace(s.Text()))
	})

	stateMarkers := []string{
		"window.__INITIAL_STATE__",
		"window.__NUXT__",
		"window.__PRELOADED_STATE__",
		"window.__APP_DATA__",
	}
	doc.Find("script").Each(func(_ int, s *goquery.Selection) {
		if len(out) >= 4 {
			return
		}
		if _, hasSrc := s.Attr("src"); hasSrc {
			return
		}
		body := s.Text()
		for _, marker := range stateMarkers {
			if len(out) >= 4 {
				return
			}
			if raw, ok := extractAssignedJSON(body, marker); ok {
				appendCandidate("embedded_json:"+marker, raw)
			}
		}
	})
	return out
}

func extractAssignedJSON(scriptText, marker string) (string, bool) {
	idx := strings.Index(scriptText, marker)
	if idx < 0 {
		return "", false
	}
	rest := scriptText[idx+len(marker):]
	eq := strings.IndexByte(rest, '=')
	if eq < 0 || eq > 16 {
		return "", false
	}
	rest = strings.TrimLeft(rest[eq+1:], " \t\r\n")
	if len(rest) == 0 || (rest[0] != '{' && rest[0] != '[') {
		return "", false
	}
	openCh := rest[0]
	closeCh := byte('}')
	if openCh == '[' {
		closeCh = ']'
	}
	depth := 0
	var quote byte
	escaped := false
	limit := len(rest)
	if limit > 1<<20 {
		limit = 1 << 20
	}
	for i := 0; i < limit; i++ {
		ch := rest[i]
		if quote != 0 {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == quote {
				quote = 0
			}
			continue
		}
		if ch == '"' || ch == '\'' {
			quote = ch
			continue
		}
		if ch == openCh {
			depth++
		} else if ch == closeCh {
			depth--
			if depth == 0 {
				return rest[:i+1], true
			}
		}
	}
	return "", false
}

// HasAppScriptBundles reports whether rawHTML looks like a hydrated client-side
// web application (external JS bundles paired with a framework mount root or
// hydration state) whose dynamic lists/filters may be loaded over XHR/Fetch.
func HasAppScriptBundles(rawHTML string) bool {
	lower := strings.ToLower(rawHTML)
	if !strings.Contains(lower, "<script") || !strings.Contains(lower, "src=") {
		return false
	}
	appMarkers := []string{
		`id="app"`,
		`id="root"`,
		`id="__next"`,
		`id="__nuxt"`,
		`data-v-`,
		`data-reactroot`,
		`__initial_state__`,
		`__next_data__`,
		`__nuxt__`,
		`__preloaded_state__`,
		`__app_data__`,
	}
	for _, m := range appMarkers {
		if strings.Contains(lower, m) {
			return true
		}
	}
	return false
}

// ExtractDOMSummary returns compact repeated selector candidates and checks whether the page is an empty SPA shell.
func ExtractDOMSummary(rawHTML string) ([]DOMSelectorSample, bool) {
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(rawHTML))
	if err != nil {
		return nil, false
	}
	doc.Find("script,style,noscript,template,svg").Remove()
	visibleText := strings.Join(strings.Fields(doc.Text()), " ")

	candidates := []string{"article", "main li", "table tbody tr", "ul.list > li", "div.card", "div.item", "[data-testid]", "h2 a", "h3 a", "a[href]"}
	var samples []DOMSelectorSample
	for _, sel := range candidates {
		selNodes := doc.Find(sel)
		cnt := selNodes.Length()
		if cnt < 2 {
			continue
		}
		var texts []string
		var links []string
		selNodes.Slice(0, minInt(3, cnt)).Each(func(_ int, node *goquery.Selection) {
			txt := strings.Join(strings.Fields(node.Text()), " ")
			if utf8.RuneCountInString(txt) > 120 {
				txt = truncateRunes(txt, 120) + "..."
			}
			if txt != "" {
				texts = append(texts, txt)
			}
			if href, ok := node.Attr("href"); ok && href != "" {
				links = append(links, href)
			} else if href, ok := node.Find("a[href]").First().Attr("href"); ok && href != "" {
				links = append(links, href)
			}
		})
		samples = append(samples, DOMSelectorSample{
			Selector:    sel,
			Count:       cnt,
			SampleTexts: texts,
			SampleLinks: links,
		})
		if len(samples) >= 8 {
			break
		}
	}

	rawLower := strings.ToLower(rawHTML)
	hasExternalBundle := strings.Contains(rawLower, "<script") && (strings.Contains(rawLower, "src=") || strings.Contains(rawLower, `type="module"`))
	spaShell := utf8.RuneCountInString(visibleText) < 200 && (strings.Contains(rawLower, `id="root"`) ||
		strings.Contains(rawLower, `id="app"`) ||
		strings.Contains(rawLower, `id="__next"`) ||
		strings.Contains(rawLower, `id="__nuxt"`) ||
		strings.Contains(rawLower, `<app-root`) ||
		strings.Contains(rawLower, `ng-version=`) ||
		strings.Contains(rawLower, "enable javascript") ||
		(utf8.RuneCountInString(visibleText) < 120 && hasExternalBundle))
	return samples, spaShell
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
