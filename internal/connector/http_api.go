package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/engine"
	"gorelay/internal/fetchgov"
	"gorelay/internal/pipeline"
)

type apiCursorState struct {
	Page      int    `json:"page,omitempty"`
	Offset    int    `json:"offset,omitempty"`
	Cursor    string `json:"cursor,omitempty"`
	PagesDone int    `json:"pages_done,omitempty"`
	Done      bool   `json:"done,omitempty"`
}

// ExecuteHTTPAPI runs a declarative APISpec through fetchgov.SafeClient with
// cycle detection and optional checkpoint.get/save resumption.
func ExecuteHTTPAPI(
	ctx context.Context,
	client *fetchgov.SafeClient,
	spec APISpec,
	params map[string]any,
	authProfile string,
	maxPagesOverride int,
	cp *engine.CheckpointHooks,
) ([]map[string]any, []acquisition.Response, error) {
	return executeHTTPAPIWithFetch(ctx, client, spec, params, authProfile, maxPagesOverride, cp, nil)
}

func executeHTTPAPIWithFetch(
	ctx context.Context,
	client *fetchgov.SafeClient,
	spec APISpec,
	params map[string]any,
	authProfile string,
	maxPagesOverride int,
	cp *engine.CheckpointHooks,
	fetchOverride func(context.Context, fetchgov.FetchRequest) (acquisition.Response, error),
) ([]map[string]any, []acquisition.Response, error) {
	if client == nil && fetchOverride == nil {
		return nil, nil, fmt.Errorf("safe client is required for http_api execution")
	}
	fetchFn := fetchOverride
	if fetchFn == nil {
		fetchFn = client.Fetch
	}
	if strings.TrimSpace(spec.URLTemplate) == "" {
		return nil, nil, fmt.Errorf("api_spec.url_template is required")
	}
	method := strings.ToUpper(strings.TrimSpace(spec.Method))
	if method == "" {
		method = http.MethodGet
	}
	maxPages := spec.MaxPages
	if maxPages <= 0 {
		maxPages = 5
	}
	if maxPages > 20 {
		maxPages = 20
	}
	if maxPagesOverride > 0 && maxPagesOverride < maxPages {
		maxPages = maxPagesOverride
	}

	startPage := 1
	if spec.StartPage != nil && *spec.StartPage >= 0 {
		startPage = *spec.StartPage
	}
	state := apiCursorState{Page: startPage}
	if cp != nil && cp.Get != nil {
		rawCP, err := cp.Get(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("load api checkpoint: %w", err)
		}
		if rawCP != nil {
			encoded, _ := json.Marshal(rawCP)
			_ = json.Unmarshal(encoded, &state)
			if state.Done {
				return nil, nil, nil
			}
			if state.Page < startPage {
				state.Page = startPage
			}
		}
	} else if params != nil {
		if p, ok := asNonNegativeInt(params["page"]); ok && p >= startPage {
			state.Page = p
		}
		if o, ok := asNonNegativeInt(params["offset"]); ok {
			state.Offset = o
		}
		if c, ok := params["cursor"].(string); ok && strings.TrimSpace(c) != "" {
			state.Cursor = strings.TrimSpace(c)
		}
	}

	remainingPages := maxPages
	if state.PagesDone > 0 && maxPagesOverride == 0 {
		remainingPages = maxPages - state.PagesDone
		if remainingPages <= 0 {
			return nil, nil, nil
		}
	}

	urlGuard := pipeline.NewJobURLSet(time.Hour, 500)
	var allRows []map[string]any
	var allEvidence []acquisition.Response

	for pageIter := 0; pageIter < remainingPages; pageIter++ {
		if err := ctx.Err(); err != nil {
			return allRows, allEvidence, err
		}
		targetURL, err := buildAPIURL(spec, params, state)
		if err != nil {
			return allRows, allEvidence, err
		}
		if !urlGuard.MarkSeen(targetURL) {
			break
		}

		body := expandTemplate(spec.BodyTemplate, params, state, spec.Pagination, false)
		headers, err := prepareAPIHeaders(spec.Headers, method, body)
		if err != nil {
			return allRows, allEvidence, err
		}

		resp, err := fetchFn(ctx, fetchgov.FetchRequest{
			URL:         targetURL,
			Method:      method,
			Headers:     headers,
			Body:        body,
			AuthProfile: authProfile,
		})
		if err != nil {
			return allRows, allEvidence, err
		}
		allEvidence = append(allEvidence, resp)
		if resp.Receipt.Status < 200 || resp.Receipt.Status >= 300 {
			excerpt := strings.TrimSpace(pipeline.SanitizeText(resp.Body))
			if len(excerpt) > 300 {
				excerpt = excerpt[:300]
			}
			if excerpt != "" {
				return allRows, allEvidence, fmt.Errorf("http_api status %d on %s: %s", resp.Receipt.Status, targetURL, excerpt)
			}
			return allRows, allEvidence, fmt.Errorf("http_api status %d on %s", resp.Receipt.Status, targetURL)
		}

		dec := json.NewDecoder(strings.NewReader(resp.Body))
		dec.UseNumber()
		var root any
		if err := dec.Decode(&root); err != nil {
			if soft := pipeline.CheckSilentDrift(nil, contract.OutputSchema{}, []acquisition.Response{resp}, false); soft != nil && soft.Code == "SOFT_BLOCK_PAGE" {
				return allRows, allEvidence, nil
			}
			return allRows, allEvidence, fmt.Errorf("http_api invalid JSON from %s: %w", targetURL, err)
		}

		pageRows, err := extractAPIRows(root, spec, params, targetURL)
		if err != nil {
			return allRows, allEvidence, err
		}
		allRows = append(allRows, pageRows...)

		pagMode := strings.ToLower(strings.TrimSpace(spec.Pagination))
		isPaginated := pagMode != "" && pagMode != "none"
		nextState, hasMore := computeNextCursor(root, spec, state, len(pageRows))
		if cp != nil && cp.Save != nil {
			var nextCursor any
			if hasMore {
				nextCursor = nextState
			} else if isPaginated && (len(pageRows) > 0 || state.PagesDone > 0) {
				nextCursor = apiCursorState{Done: true, PagesDone: state.PagesDone + 1}
			}
			if err := cp.Save(ctx, nextCursor, pageRows, []acquisition.Response{resp}); err != nil {
				return allRows, allEvidence, err
			}
		}
		if !hasMore || len(pageRows) == 0 {
			break
		}
		state = nextState
	}
	return allRows, allEvidence, nil
}

func buildAPIURL(spec APISpec, params map[string]any, state apiCursorState) (string, error) {
	expanded := expandTemplate(spec.URLTemplate, params, state, spec.Pagination, true)
	if unresolved := findUnresolvedPlaceholders(expanded); len(unresolved) > 0 {
		return "", fmt.Errorf("unresolved template placeholder(s) %v in url_template; pass matching keys in params (both {param} and {{param}} placeholders are supported)", unresolved)
	}
	u, err := url.Parse(expanded)
	if err != nil {
		return "", fmt.Errorf("invalid expanded url_template: %w", err)
	}
	pagMode := strings.ToLower(strings.TrimSpace(spec.Pagination))
	if pagMode == "" || pagMode == "none" {
		return u.String(), nil
	}
	q := u.Query()
	paramName := spec.PageParam
	switch pagMode {
	case "page":
		if paramName == "" {
			paramName = "page"
		}
		if !hasPlaceholder(spec.URLTemplate, "page") {
			q.Set(paramName, strconv.Itoa(state.Page))
		}
	case "offset":
		if paramName == "" {
			paramName = "offset"
		}
		if !hasPlaceholder(spec.URLTemplate, "offset") {
			q.Set(paramName, strconv.Itoa(state.Offset))
		}
	case "cursor":
		if paramName == "" {
			paramName = "cursor"
		}
		if state.Cursor != "" && !hasPlaceholder(spec.URLTemplate, "cursor") {
			q.Set(paramName, state.Cursor)
		}
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func hasPlaceholder(tpl, name string) bool {
	return strings.Contains(tpl, "{"+name+"}") || strings.Contains(tpl, "{{"+name+"}}")
}

func findUnresolvedPlaceholders(s string) []string {
	var found []string
	seen := make(map[string]bool)
	for i := 0; i < len(s); i++ {
		if s[i] != '{' {
			continue
		}
		double := i+1 < len(s) && s[i+1] == '{'
		start := i + 1
		if double {
			start = i + 2
		}
		end := start
		for end < len(s) {
			c := s[end]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
				end++
				continue
			}
			break
		}
		if end == start || end >= len(s) || s[end] != '}' {
			continue
		}
		tokenEnd := end + 1
		if double {
			if tokenEnd >= len(s) || s[tokenEnd] != '}' {
				continue
			}
			tokenEnd++
		}
		tok := s[i:tokenEnd]
		if !seen[tok] {
			seen[tok] = true
			found = append(found, tok)
		}
		i = tokenEnd - 1
	}
	return found
}

func expandTemplate(tpl string, params map[string]any, state apiCursorState, pagMode string, escapeQuery bool) string {
	if tpl == "" {
		return ""
	}
	out := tpl
	val := func(raw string) string {
		if escapeQuery {
			return url.QueryEscape(raw)
		}
		return raw
	}
	replaceKey := func(name, replacement string) {
		out = strings.ReplaceAll(out, "{{"+name+"}}", replacement)
		out = strings.ReplaceAll(out, "{"+name+"}", replacement)
	}
	// Only let declarative pagination state own {page}/{offset}/{cursor} when
	// pagination is active; when pagination is "none", caller params own them.
	switch strings.ToLower(strings.TrimSpace(pagMode)) {
	case "page":
		replaceKey("page", val(strconv.Itoa(state.Page)))
	case "offset":
		replaceKey("offset", val(strconv.Itoa(state.Offset)))
	case "cursor":
		replaceKey("cursor", val(state.Cursor))
	}
	for k, v := range params {
		replaceKey(k, val(fmt.Sprint(v)))
	}
	return out
}

func asNonNegativeInt(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, x >= 0
	case int64:
		return int(x), x >= 0
	case float64:
		return int(x), x >= 0 && float64(int(x)) == x
	case json.Number:
		if n, err := x.Int64(); err == nil && n >= 0 {
			return int(n), true
		}
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil && n >= 0 {
			return n, true
		}
	}
	return 0, false
}

func extractAPIRows(root any, spec APISpec, params map[string]any, sourceURL string) ([]map[string]any, error) {
	target := root
	if spec.ItemsPath != "" {
		var ok bool
		target, ok = evalJSONPointer(root, spec.ItemsPath)
		if !ok {
			return nil, fmt.Errorf("items_path %q not found in API JSON (%s)", spec.ItemsPath, describeJSONRoot(root))
		}
	}
	var items []any
	switch v := target.(type) {
	case []any:
		items = v
	case map[string]any:
		items = []any{v}
	default:
		return nil, fmt.Errorf("items_path %q resolved to %T, expected array or object", spec.ItemsPath, target)
	}

	out := make([]map[string]any, 0, len(items))
	for _, entry := range items {
		obj, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		row := make(map[string]any)
		if len(spec.FieldMapping) == 0 {
			for k, v := range obj {
				row[k] = v
			}
		} else {
			for targetField, ptr := range spec.FieldMapping {
				if val, ok := evalParamFieldMapping(ptr, params); ok {
					row[targetField] = val
					continue
				}
				if val, exists := evalJSONPointer(obj, ptr); exists {
					row[targetField] = val
				}
			}
		}
		if _, hasURL := row["source_url"]; !hasURL {
			row["source_url"] = sourceURL
		}
		if _, hasEv := row["_evidence_url"]; !hasEv {
			row["_evidence_url"] = sourceURL
		}
		out = append(out, row)
	}
	return out, nil
}

// evalParamFieldMapping lets declarative http_api field_mapping inject runtime
// parameters into every extracted row via "{param}" or "{{param}}" placeholders
// (preventing cross-parameter entity_keys collisions when the upstream JSON omits
// the parameter, e.g. package name in URL path).
func evalParamFieldMapping(ptr string, params map[string]any) (any, bool) {
	trimmed := strings.TrimSpace(ptr)
	if len(trimmed) < 3 || !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return nil, false
	}
	name := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(trimmed, "{{"), "}}"))
	if name == trimmed {
		name = strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	}
	if name == "" || strings.ContainsAny(name, "/{}") || params == nil {
		return nil, false
	}
	val, ok := params[name]
	return val, ok
}

func computeNextCursor(root any, spec APISpec, cur apiCursorState, gotRows int) (apiCursorState, bool) {
	mode := strings.ToLower(strings.TrimSpace(spec.Pagination))
	if mode == "" || mode == "none" || gotRows == 0 {
		return apiCursorState{}, false
	}
	next := cur
	next.PagesDone++
	switch mode {
	case "page":
		if spec.NextCursorPath != "" {
			v, ok := evalJSONPointer(root, spec.NextCursorPath)
			if !ok || v == nil || v == "" || v == false {
				return apiCursorState{}, false
			}
		}
		next.Page = cur.Page + 1
		return next, true
	case "offset":
		next.Offset = cur.Offset + gotRows
		return next, true
	case "cursor":
		if spec.NextCursorPath == "" {
			return apiCursorState{}, false
		}
		val, ok := evalJSONPointer(root, spec.NextCursorPath)
		if !ok || val == nil {
			return apiCursorState{}, false
		}
		s := strings.TrimSpace(fmt.Sprint(val))
		if s == "" || s == "<nil>" {
			return apiCursorState{}, false
		}
		next.Cursor = s
		return next, true
	default:
		return apiCursorState{}, false
	}
}

func evalJSONPointer(node any, ptr string) (any, bool) {
	if ptr == "" || ptr == "/" {
		return node, true
	}
	path := ptr
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	cur := node
	for _, raw := range strings.Split(path[1:], "/") {
		key := strings.ReplaceAll(strings.ReplaceAll(raw, "~1", "/"), "~0", "~")
		switch typed := cur.(type) {
		case map[string]any:
			val, ok := typed[key]
			if !ok {
				return nil, false
			}
			cur = val
		case []any:
			idx, err := strconv.Atoi(key)
			if err != nil || idx < 0 || idx >= len(typed) {
				return nil, false
			}
			cur = typed[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

func isValidHTTPHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if isAlpha || isDigit {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		default:
			return false
		}
	}
	return true
}

func prepareAPIHeaders(raw map[string]string, method, body string) (map[string]string, error) {
	out := make(map[string]string, len(raw)+1)
	hasContentType := false
	for k, v := range raw {
		if !isValidHTTPHeaderName(k) {
			return nil, fmt.Errorf("invalid HTTP header field name %q in api_spec.headers; use plain ASCII header names without quotes or whitespace", k)
		}
		if strings.EqualFold(k, "Content-Type") {
			hasContentType = true
		}
		out[k] = v
	}
	if !hasContentType && strings.TrimSpace(body) != "" && (method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch) {
		trimmed := strings.TrimSpace(body)
		if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
			out["Content-Type"] = "application/json"
		} else if strings.Contains(trimmed, "=") && !strings.ContainsAny(trimmed, "\r\n<>") {
			out["Content-Type"] = "application/x-www-form-urlencoded"
		}
	}
	return out, nil
}

func describeJSONRoot(root any) string {
	var parts []string
	switch v := root.(type) {
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) > 12 {
			keys = append(keys[:12], "...")
		}
		parts = append(parts, fmt.Sprintf("root object keys: [%s]", strings.Join(keys, ", ")))
	case []any:
		parts = append(parts, fmt.Sprintf("root array(len=%d); use items_path=\"\"", len(v)))
	default:
		parts = append(parts, fmt.Sprintf("root type: %T", root))
	}
	if raw, err := json.Marshal(root); err == nil {
		s := string(raw)
		if len(s) > 220 {
			s = s[:220] + "..."
		}
		parts = append(parts, "preview: "+s)
	}
	return strings.Join(parts, "; ")
}
