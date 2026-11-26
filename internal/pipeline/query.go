package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gorelay/internal/contract"
	"gorm.io/gorm"
)

const maxQueryScanRows = 5000

var (
	reHTTPURL      = regexp.MustCompile(`https?://[^\s<>"'` + "`" + `()\[\]]+`)
	reMarkdownLink = regexp.MustCompile(`\[([^\]\n]{1,60})\]\((https?://[^\s<>"'` + "`" + `()\[\]]+)\)`)
)

// FilterCondition defines a single deterministic predicate over a cleaned record field.
type FilterCondition struct {
	Field string `json:"field"`
	Op    string `json:"op,omitempty"` // eq | ne | gt | gte | lt | lte | contains | icontains | prefix | suffix | regex
	Value any    `json:"value"`
}

// URLExtractSpec extracts matching URLs from a text field (e.g. release notes body)
// on matched records without transferring bulky full-text bodies to the host LLM.
type URLExtractSpec struct {
	Field   string `json:"field"`
	Pattern string `json:"pattern,omitempty"` // case-insensitive substring filter on URL
	Regex   string `json:"regex,omitempty"`   // regex filter on URL
}

// RecordQuery runs deterministic pure-Go projection, filtering, sorting, grouping,
// and URL extraction over cleaned records without mutating stored MySQL rows.
type RecordQuery struct {
	Fields        []string          `json:"fields,omitempty"`
	ExcludeFields []string          `json:"exclude_fields,omitempty"`
	MaxFieldChars int               `json:"max_field_chars,omitempty"`
	Where         []FilterCondition `json:"where,omitempty"`
	OrderBy       string            `json:"order_by,omitempty"`
	Limit         int               `json:"limit,omitempty"`
	GroupBy           string            `json:"group_by,omitempty"`
	GroupPrefix       int               `json:"group_prefix,omitempty"`
	ExtractURLs       *URLExtractSpec   `json:"extract_urls,omitempty"`
	IncludeProvenance bool              `json:"include_provenance,omitempty"`
}

func (q *RecordQuery) IsEmpty() bool {
	if q == nil {
		return true
	}
	return len(q.Fields) == 0 &&
		len(q.ExcludeFields) == 0 &&
		q.MaxFieldChars <= 0 &&
		len(q.Where) == 0 &&
		strings.TrimSpace(q.OrderBy) == "" &&
		q.Limit <= 0 &&
		strings.TrimSpace(q.GroupBy) == "" &&
		!q.IncludeProvenance &&
		(q.ExtractURLs == nil || strings.TrimSpace(q.ExtractURLs.Field) == "")
}

// WantsRows reports whether the caller expects row records back.
// Pure group_by / extract_urls queries follow SQL aggregate semantics and omit row records
// unless the caller explicitly requests row fields, exclude_fields, or sort order.
func (q *RecordQuery) WantsRows() bool {
	if q == nil {
		return true
	}
	isAggOrExtract := strings.TrimSpace(q.GroupBy) != "" || (q.ExtractURLs != nil && strings.TrimSpace(q.ExtractURLs.Field) != "")
	if !isAggOrExtract {
		return true
	}
	return len(q.Fields) > 0 || len(q.ExcludeFields) > 0 || strings.TrimSpace(q.OrderBy) != ""
}

type snapRegistry struct {
	refs []string
	idx  map[string]int
}

func newSnapRegistry() *snapRegistry {
	return &snapRegistry{idx: make(map[string]int)}
}

func (r *snapRegistry) add(ref string) int {
	if ref == "" {
		return -1
	}
	if i, ok := r.idx[ref]; ok {
		return i
	}
	i := len(r.refs)
	r.idx[ref] = i
	r.refs = append(r.refs, ref)
	return i
}

// ParseRecordQuery converts a generic JSON object map into a validated RecordQuery.
func ParseRecordQuery(raw map[string]any) (*RecordQuery, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid query object: %w", err)
	}
	var q RecordQuery
	dec := json.NewDecoder(strings.NewReader(string(encoded)))
	dec.UseNumber()
	if err := dec.Decode(&q); err != nil {
		return nil, fmt.Errorf("invalid query format: %w", err)
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if q.IsEmpty() {
		return nil, nil
	}
	return &q, nil
}

func (q *RecordQuery) Validate() error {
	if q == nil {
		return nil
	}
	if q.Limit < 0 {
		return fmt.Errorf("query.limit must be >= 0")
	}
	if q.MaxFieldChars < 0 {
		return fmt.Errorf("query.max_field_chars must be >= 0")
	}
	if q.GroupPrefix < 0 {
		return fmt.Errorf("query.group_prefix must be >= 0")
	}
	if q.ExtractURLs != nil {
		q.ExtractURLs.Field = strings.TrimSpace(q.ExtractURLs.Field)
		if q.ExtractURLs.Regex != "" {
			if _, err := regexp.Compile(q.ExtractURLs.Regex); err != nil {
				return fmt.Errorf("query.extract_urls invalid regex: %w", err)
			}
		}
	}
	for i := range q.Where {
		c := &q.Where[i]
		c.Field = strings.TrimSpace(c.Field)
		if c.Field == "" {
			return fmt.Errorf("query.where[%d].field is required", i)
		}
		op := strings.ToLower(strings.TrimSpace(c.Op))
		if op == "" {
			op = "eq"
		}
		switch op {
		case "eq", "ne", "gt", "gte", "lt", "lte", "contains", "icontains", "prefix", "suffix":
			c.Op = op
		case "exists", "is_null":
			c.Op = op
			if _, err := parseUnaryBoolFilterValue(op, c.Value); err != nil {
				return fmt.Errorf("query.where[%d]: %w", i, err)
			}
		case "regex":
			c.Op = op
			if _, err := regexp.Compile(stringifyValue(c.Value)); err != nil {
				return fmt.Errorf("query.where[%d] invalid regex: %w", i, err)
			}
		default:
			return fmt.Errorf("query.where[%d] unsupported op %q", i, c.Op)
		}
	}
	return nil
}

type decodedRecord struct {
	row SourceRecord
	obj map[string]any
}

func decodeSourceRecords(rows []SourceRecord) []decodedRecord {
	decoded := make([]decodedRecord, len(rows))
	for i, r := range rows {
		decoded[i] = decodedRecord{row: r, obj: decodePayloadMap(r.PayloadJSON)}
	}
	return decoded
}

func (s *Store) sourceLoadLock(sourceID string) *sync.Mutex {
	s.loadMu.Lock()
	defer s.loadMu.Unlock()
	if s.loading == nil {
		s.loading = make(map[string]*sync.Mutex)
	}
	m, ok := s.loading[sourceID]
	if !ok {
		m = &sync.Mutex{}
		s.loading[sourceID] = m
	}
	return m
}

func (s *Store) loadDecodedRecords(ctx context.Context, sourceID string, jobID uint64, versionStamp string) ([]decodedRecord, int64, string, bool, error) {
	useCache := sourceID != "" && versionStamp != ""
	if _, limited := contract.CallerFromContext(ctx); limited && jobID == 0 {
		useCache = false
	}
	cacheKey := sourceID
	if jobID > 0 {
		cacheKey = sourceID + "#" + strconv.FormatUint(jobID, 10)
	}
	if useCache {
		s.cacheMu.RLock()
		if entry := s.rowCache[cacheKey]; entry != nil && entry.versionStamp == versionStamp {
			dec, tot, notice, unreconstruct := entry.decoded, entry.total, entry.notice, entry.unreconstruct
			s.cacheMu.RUnlock()
			return dec, tot, notice, unreconstruct, nil
		}
		s.cacheMu.RUnlock()

		// Coalesce concurrent cache misses per scope key so MySQL is scanned once.
		mu := s.sourceLoadLock(cacheKey)
		mu.Lock()
		defer mu.Unlock()
		s.cacheMu.RLock()
		if entry := s.rowCache[cacheKey]; entry != nil && entry.versionStamp == versionStamp {
			dec, tot, notice, unreconstruct := entry.decoded, entry.total, entry.notice, entry.unreconstruct
			s.cacheMu.RUnlock()
			return dec, tot, notice, unreconstruct, nil
		}
		s.cacheMu.RUnlock()
	}

	scope, err := s.scopedRecordsQuery(ctx, sourceID, jobID)
	if err != nil {
		return nil, 0, "", false, err
	}
	if scope.Unreconstruct {
		return nil, 0, scope.Notice, true, nil
	}
	var rows []SourceRecord
	if err := scope.Query.Select(scope.SelectCols).Order("source_records.id ASC").Limit(maxQueryScanRows).Find(&rows).Error; err != nil {
		return nil, 0, "", false, err
	}
	total := int64(len(rows))
	if len(rows) == maxQueryScanRows {
		countScope, err := s.scopedRecordsQuery(ctx, sourceID, jobID)
		if err != nil {
			return nil, 0, "", false, err
		}
		if err := countScope.Query.Count(&total).Error; err != nil {
			return nil, 0, "", false, err
		}
	}
	decoded := decodeSourceRecords(rows)

	if useCache {
		s.cacheMu.Lock()
		if s.rowCache == nil {
			s.rowCache = make(map[string]*cachedDecodedSet, 16)
		}
		if len(s.rowCache) >= 64 {
			for k := range s.rowCache {
				delete(s.rowCache, k)
				break
			}
		}
		s.rowCache[cacheKey] = &cachedDecodedSet{
			sourceID:     sourceID,
			versionStamp: versionStamp,
			total:        total,
			decoded:      decoded,
			notice:       scope.Notice,
			loadedAt:     time.Now(),
		}
		s.cacheMu.Unlock()
	}
	return decoded, total, scope.Notice, false, nil
}

// DeliverRecordsPageWithQuery runs deterministic server-side query pushdown
// capped to DefaultMCPQueryMaxBytes to avoid bloating LLM context.
func (s *Store) DeliverRecordsPageWithQuery(
	ctx context.Context,
	sourceID string,
	jobID uint64,
	cursor string,
	maxBytes, pageSize int,
	baseURL string,
	query *RecordQuery,
) (DeliveredPage, error) {
	return s.DeliverRecordsPageWithQueryStamped(ctx, sourceID, jobID, "", cursor, maxBytes, pageSize, baseURL, query)
}

// DeliverRecordsPageWithQueryStamped reuses pre-decoded records when versionStamp matches
// the connector's latest committed version/timestamp in MySQL (safe across multi-process workers).
func (s *Store) DeliverRecordsPageWithQueryStamped(
	ctx context.Context,
	sourceID string,
	jobID uint64,
	versionStamp string,
	cursor string,
	maxBytes, pageSize int,
	baseURL string,
	query *RecordQuery,
) (DeliveredPage, error) {
	if query == nil || query.IsEmpty() {
		return s.DeliverRecordsPage(ctx, sourceID, jobID, cursor, maxBytes, pageSize, baseURL)
	}
	if err := query.Validate(); err != nil {
		return DeliveredPage{}, err
	}
	decoded, total, notice, unreconstruct, err := s.loadDecodedRecords(ctx, sourceID, jobID, versionStamp)
	if err != nil {
		return DeliveredPage{}, err
	}
	if unreconstruct {
		return DeliveredPage{SourceID: sourceID, JobID: jobID, Mode: "query", Records: []map[string]any{}, Summary: notice}, nil
	}
	page, err := applyDecodedRecordQuery(decoded, total, sourceID, jobID, cursor, maxBytes, pageSize, baseURL, query)
	if err != nil {
		return DeliveredPage{}, err
	}
	if notice != "" {
		if page.Summary != "" {
			page.Summary = notice + " " + page.Summary
		} else {
			page.Summary = notice
		}
	}
	return page, nil
}

// DeliverRecordsMultiQuery runs up to MaxMCPMultiQueries named RecordQuery views in a single
// read, bounding the combined payload to DefaultMCPMultiQueryMaxBytes.
func (s *Store) DeliverRecordsMultiQuery(
	ctx context.Context,
	sourceID string,
	jobID uint64,
	maxBytes, pageSize int,
	baseURL string,
	queries map[string]*RecordQuery,
) (DeliveredPage, error) {
	return s.DeliverRecordsMultiQueryStamped(ctx, sourceID, jobID, "", maxBytes, pageSize, baseURL, queries)
}

// DeliverRecordsMultiQueryStamped runs named views against version-stamped pre-decoded records.
func (s *Store) DeliverRecordsMultiQueryStamped(
	ctx context.Context,
	sourceID string,
	jobID uint64,
	versionStamp string,
	maxBytes, pageSize int,
	baseURL string,
	queries map[string]*RecordQuery,
) (DeliveredPage, error) {
	if len(queries) == 0 {
		return s.DeliverReceipt(ctx, sourceID, jobID, baseURL)
	}
	if len(queries) > MaxMCPMultiQueries {
		return DeliveredPage{}, fmt.Errorf("queries supports at most %d named views per call", MaxMCPMultiQueries)
	}
	for name, q := range queries {
		if strings.TrimSpace(name) == "" {
			return DeliveredPage{}, fmt.Errorf("queries keys must be non-empty")
		}
		if err := q.Validate(); err != nil {
			return DeliveredPage{}, fmt.Errorf("queries[%q]: %w", name, err)
		}
	}
	decoded, total, notice, unreconstruct, err := s.loadDecodedRecords(ctx, sourceID, jobID, versionStamp)
	if err != nil {
		return DeliveredPage{}, err
	}
	if unreconstruct {
		return DeliveredPage{SourceID: sourceID, JobID: jobID, Mode: "multi_query", Views: map[string]*QueryView{}, Summary: notice}, nil
	}
	page, err := applyDecodedRecordQueries(decoded, total, sourceID, jobID, maxBytes, pageSize, baseURL, queries)
	if err != nil {
		return DeliveredPage{}, err
	}
	if notice != "" {
		if page.Summary != "" {
			page.Summary = notice + " " + page.Summary
		} else {
			page.Summary = notice
		}
	}
	return page, nil
}

// ApplyRecordQueries evaluates multiple named RecordQuery views deterministically over rows.
// Pure aggregate/extract views run first so their minimal footprint never starves row-returning views.
func ApplyRecordQueries(
	rows []SourceRecord,
	total int64,
	sourceID string,
	jobID uint64,
	maxBytes, pageSize int,
	baseURL string,
	queries map[string]*RecordQuery,
) (DeliveredPage, error) {
	return applyDecodedRecordQueries(decodeSourceRecords(rows), total, sourceID, jobID, maxBytes, pageSize, baseURL, queries)
}

func applyDecodedRecordQueries(
	decoded []decodedRecord,
	total int64,
	sourceID string,
	jobID uint64,
	maxBytes, pageSize int,
	baseURL string,
	queries map[string]*RecordQuery,
) (DeliveredPage, error) {
	if len(queries) == 0 {
		return DeliveredPage{
			SourceID: sourceID,
			JobID:    jobID,
			Mode:     "multi_query",
			Total:    total,
			Views:    map[string]*QueryView{},
		}, nil
	}
	if len(queries) > MaxMCPMultiQueries {
		return DeliveredPage{}, fmt.Errorf("queries supports at most %d named views per call", MaxMCPMultiQueries)
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMCPSafetyMaxBytes
	}

	var aggKeys, rowKeys []string
	for k, q := range queries {
		if q != nil && !q.WantsRows() {
			aggKeys = append(aggKeys, k)
		} else {
			rowKeys = append(rowKeys, k)
		}
	}
	sort.Strings(aggKeys)
	sort.Strings(rowKeys)

	reg := newSnapRegistry()
	out := DeliveredPage{
		SourceID: sourceID,
		JobID:    jobID,
		Mode:     "multi_query",
		Total:    total,
		Views:    make(map[string]*QueryView, len(queries)),
	}
	remaining := maxBytes
	totalReturned := 0
	type deferredView struct {
		view     *QueryView
		snapIdxs []int
	}
	var allViews []deferredView

	// Pass 1: pure aggregate / URL-extract views (typically 50–350 B each).
	for _, k := range aggKeys {
		q := queries[k]
		sub, snapIdxs, err := evalDecodedRecordQuery(decoded, total, sourceID, jobID, "", remaining, pageSize, q, reg)
		if err != nil {
			return DeliveredPage{}, fmt.Errorf("queries[%q]: %w", k, err)
		}
		v := &QueryView{
			Matched:       sub.Matched,
			Groups:        sub.Groups,
			ExtractedURLs: sub.ExtractedURLs,
			URLLabels:     sub.URLLabels,
		}
		out.Views[k] = v
		allViews = append(allViews, deferredView{view: v, snapIdxs: snapIdxs})
		if raw, mErr := json.Marshal(v); mErr == nil {
			remaining -= len(raw)
		}
	}

	// Pass 2: row-returning views share the actual remaining safety budget dynamically.
	for idx, k := range rowKeys {
		q := queries[k]
		if q == nil {
			q = &RecordQuery{}
		}
		viewsLeft := len(rowKeys) - idx
		viewBudget := remaining
		if viewsLeft > 1 {
			viewBudget = remaining / viewsLeft
		}
		if viewBudget < 512 {
			viewBudget = 512
		}
		sub, snapIdxs, err := evalDecodedRecordQuery(decoded, total, sourceID, jobID, "", viewBudget, pageSize, q, reg)
		if err != nil {
			return DeliveredPage{}, fmt.Errorf("queries[%q]: %w", k, err)
		}
		v := &QueryView{
			Matched:           sub.Matched,
			Returned:          sub.Returned,
			Groups:            sub.Groups,
			ExtractedURLs:     sub.ExtractedURLs,
			URLLabels:         sub.URLLabels,
			TruncatedToBudget: sub.TruncatedToBudget,
			NextCursor:        sub.NextCursor,
			Records:           sub.Records,
		}
		out.Views[k] = v
		allViews = append(allViews, deferredView{view: v, snapIdxs: snapIdxs})
		if raw, mErr := json.Marshal(v); mErr == nil {
			remaining -= len(raw)
		}
		totalReturned += sub.Returned
		if sub.TruncatedToBudget {
			out.TruncatedToBudget = true
		}
	}

	// Attach compact _snapshot_idx per row only when multiple distinct snapshots are present.
	if len(reg.refs) > 1 {
		for _, dv := range allViews {
			for i, rec := range dv.view.Records {
				if i < len(dv.snapIdxs) && dv.snapIdxs[i] >= 0 {
					rec["_snapshot_idx"] = dv.snapIdxs[i]
				}
			}
		}
	}
	out.SnapshotRefs = reg.refs
	out.Returned = totalReturned
	if out.TruncatedToBudget {
		out.ExportURLs = buildExportURLs(baseURL, sourceID, jobID)
	}
	return out, nil
}

// ApplyRecordQuery evaluates RecordQuery deterministically in memory over SourceRecord rows.
func ApplyRecordQuery(
	rows []SourceRecord,
	total int64,
	sourceID string,
	jobID uint64,
	cursor string,
	maxBytes, pageSize int,
	baseURL string,
	query *RecordQuery,
) (DeliveredPage, error) {
	return applyDecodedRecordQuery(decodeSourceRecords(rows), total, sourceID, jobID, cursor, maxBytes, pageSize, baseURL, query)
}

func applyDecodedRecordQuery(
	decoded []decodedRecord,
	total int64,
	sourceID string,
	jobID uint64,
	cursor string,
	maxBytes, pageSize int,
	baseURL string,
	query *RecordQuery,
) (DeliveredPage, error) {
	reg := newSnapRegistry()
	page, snapIdxs, err := evalDecodedRecordQuery(decoded, total, sourceID, jobID, cursor, maxBytes, pageSize, query, reg)
	if err != nil {
		return DeliveredPage{}, err
	}
	if len(reg.refs) > 1 {
		for i, rec := range page.Records {
			if i < len(snapIdxs) && snapIdxs[i] >= 0 {
				rec["_snapshot_idx"] = snapIdxs[i]
			}
		}
	}
	page.SnapshotRefs = reg.refs
	if page.TruncatedToBudget {
		page.ExportURLs = buildExportURLs(baseURL, sourceID, jobID)
	}
	return page, nil
}

func evalDecodedRecordQuery(
	decoded []decodedRecord,
	total int64,
	sourceID string,
	jobID uint64,
	cursor string,
	maxBytes, pageSize int,
	query *RecordQuery,
	reg *snapRegistry,
) (DeliveredPage, []int, error) {
	if err := query.Validate(); err != nil {
		return DeliveredPage{}, nil, err
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMCPSafetyMaxBytes
	}
	if pageSize <= 0 || pageSize > DefaultMCPPageSize {
		pageSize = DefaultMCPPageSize
	}

	matched, err := filterRecordQuery(decoded, query)
	if err != nil {
		return DeliveredPage{}, nil, err
	}
	groups := groupRecordQuery(matched, query)

	var urlRegex *regexp.Regexp
	if query.ExtractURLs != nil && query.ExtractURLs.Regex != "" {
		urlRegex, _ = regexp.Compile(query.ExtractURLs.Regex)
	}

	page := DeliveredPage{
		SourceID: sourceID,
		JobID:    jobID,
		Mode:     "query",
		Total:    total,
		Matched:  len(matched),
		Groups:   groups,
	}
	seenURLs := make(map[string]bool)
	urlLabels := make(map[string]string)
	if query.ExtractURLs != nil && query.ExtractURLs.Field != "" {
		for _, item := range matched {
			extractMatchingURLs(item.obj, query.ExtractURLs, urlRegex, seenURLs, &page.ExtractedURLs, urlLabels)
			if len(page.ExtractedURLs) >= 20 {
				break
			}
		}
	}
	if len(urlLabels) > 0 {
		page.URLLabels = urlLabels
	}

	// Pure aggregate / extract query: preserve provenance in snapshot_refs and omit row records.
	if !query.WantsRows() {
		for _, item := range matched {
			reg.add(item.row.SnapshotRef)
		}
		return page, nil, nil
	}

	sortRecordQuery(matched, query)

	offset := 0
	if cursor != "" {
		parsed, err := strconv.Atoi(cursor)
		if err != nil || parsed < 0 {
			return DeliveredPage{}, nil, fmt.Errorf("invalid query cursor %q", cursor)
		}
		offset = parsed
	}
	if offset > len(matched) {
		offset = len(matched)
	}
	window := matched[offset:]
	limit := pageSize
	if query.Limit > 0 && query.Limit < limit {
		limit = query.Limit
	}

	maxFieldChars := query.MaxFieldChars
	if maxFieldChars <= 0 {
		maxFieldChars = DefaultQueryFieldChars
	} else if maxFieldChars > 1024 {
		maxFieldChars = 1024
	}

	// Account for actual non-row bytes already in this view instead of a magic offset.
	bytesUsed := 0
	if len(page.Groups) > 0 {
		if b, err := json.Marshal(page.Groups); err == nil {
			bytesUsed += len(b)
		}
	}
	if len(page.ExtractedURLs) > 0 {
		if b, err := json.Marshal(page.ExtractedURLs); err == nil {
			bytesUsed += len(b)
		}
	}
	if len(page.URLLabels) > 0 {
		if b, err := json.Marshal(page.URLLabels); err == nil {
			bytesUsed += len(b)
		}
	}

	snapIdxs := make([]int, 0, min(len(window), limit))
	for i, item := range window {
		if i >= limit {
			if offset+i < len(matched) && (query.Limit == 0 || offset+i < query.Limit) {
				page.NextCursor = strconv.Itoa(offset + i)
			}
			break
		}
		proj := projectRecord(item.obj, query, maxFieldChars)
		if item.row.SnapshotRef == "" && item.row.Provenance == "unmatched" {
			proj["_provenance"] = "unmatched"
		}
		rowBytes, _ := json.Marshal(proj)
		// Reserve 20 bytes for optional "_snapshot_idx":N field + JSON comma.
		if bytesUsed+len(rowBytes)+20 > maxBytes && len(page.Records) > 0 {
			page.TruncatedToBudget = true
			page.NextCursor = strconv.Itoa(offset + i)
			break
		}
		bytesUsed += len(rowBytes) + 20
		page.Records = append(page.Records, proj)
		snapIdxs = append(snapIdxs, reg.add(item.row.SnapshotRef))
	}
	page.Returned = len(page.Records)
	if len(matched) > page.Returned && page.NextCursor != "" && page.TruncatedToBudget {
		page.Summary = fmt.Sprintf("Query returned %d of %d matched (%d total); pass cursor=%s or export_urls.", page.Returned, len(matched), total, page.NextCursor)
	}
	return page, snapIdxs, nil
}

func compileQueryRegexes(where []FilterCondition) (map[int]*regexp.Regexp, error) {
	compiled := make(map[int]*regexp.Regexp)
	for i, cond := range where {
		if cond.Op == "regex" {
			re, err := regexp.Compile(stringifyValue(cond.Value))
			if err != nil {
				return nil, err
			}
			compiled[i] = re
		}
	}
	return compiled, nil
}

func (s *Store) streamScopedRecords(
	ctx context.Context,
	sourceID string,
	jobID uint64,
	afterID uint64,
	batchSize, maxScan int,
	fn func(batch []SourceRecord) (stop bool, err error),
) (scanned int, hasMore bool, lastID uint64, notice string, unreconstruct bool, err error) {
	scope, err := s.scopedRecordsQuery(ctx, sourceID, jobID)
	if err != nil {
		return 0, false, 0, "", false, err
	}
	if scope.Unreconstruct {
		return 0, false, 0, scope.Notice, true, nil
	}
	if batchSize <= 0 {
		batchSize = 1000
	}
	cursorID := afterID
	for {
		if err := ctx.Err(); err != nil {
			return scanned, false, lastID, scope.Notice, false, err
		}
		fetchLimit := batchSize
		if maxScan > 0 {
			rem := maxScan - scanned
			if rem <= 0 {
				var probe []uint64
				if pErr := scope.Query.Session(&gorm.Session{}).
					Where("source_records.id > ?", cursorID).
					Order("source_records.id ASC").Limit(1).
					Pluck("source_records.id", &probe).Error; pErr != nil {
					return scanned, false, lastID, scope.Notice, false, pErr
				}
				return scanned, len(probe) > 0, lastID, scope.Notice, false, nil
			}
			if rem < fetchLimit {
				fetchLimit = rem + 1
			}
		}
		var rows []SourceRecord
		if qErr := scope.Query.Session(&gorm.Session{}).
			Where("source_records.id > ?", cursorID).
			Select(scope.SelectCols).
			Order("source_records.id ASC").
			Limit(fetchLimit).
			Find(&rows).Error; qErr != nil {
			return scanned, false, lastID, scope.Notice, false, qErr
		}
		if len(rows) == 0 {
			return scanned, false, lastID, scope.Notice, false, nil
		}
		reachedEnd := len(rows) < fetchLimit
		if maxScan > 0 && scanned+len(rows) > maxScan {
			rows = rows[:maxScan-scanned]
			hasMore = true
		}
		if len(rows) > 0 {
			cursorID = rows[len(rows)-1].ID
			lastID = cursorID
			scanned += len(rows)
			stop, cbErr := fn(rows)
			if cbErr != nil {
				return scanned, hasMore, lastID, scope.Notice, false, cbErr
			}
			if stop {
				return scanned, hasMore, lastID, scope.Notice, false, nil
			}
		}
		if hasMore || reachedEnd {
			return scanned, hasMore, lastID, scope.Notice, false, nil
		}
	}
}

func filterRecordQuery(decoded []decodedRecord, query *RecordQuery) ([]decodedRecord, error) {
	compiled, err := compileQueryRegexes(query.Where)
	if err != nil {
		return nil, err
	}
	matched := make([]decodedRecord, 0, len(decoded))
	for _, item := range decoded {
		if matchAllConditions(item.obj, query.Where, compiled) {
			matched = append(matched, item)
		}
	}
	return matched, nil
}

func groupRecordQuery(matched []decodedRecord, query *RecordQuery) map[string]int {
	field := strings.TrimSpace(query.GroupBy)
	if field == "" {
		return nil
	}
	groups := make(map[string]int)
	for _, item := range matched {
		key := stringifyValue(item.obj[field])
		if key == "" {
			key = "(empty)"
		}
		if query.GroupPrefix > 0 {
			runes := []rune(key)
			key = string(runes[:min(len(runes), query.GroupPrefix)])
		}
		groups[key]++
	}
	return groups
}

func sortRecordQuery(matched []decodedRecord, query *RecordQuery) {
	field, desc := parseOrderBy(query.OrderBy)
	if field == "" {
		return
	}
	sort.SliceStable(matched, func(i, j int) bool {
		left, hasLeft := matched[i].obj[field]
		right, hasRight := matched[j].obj[field]
		if !hasLeft || !hasRight {
			return hasLeft
		}
		cmp := compareValues(left, right)
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

func extractMatchingURLs(obj map[string]any, spec *URLExtractSpec, re *regexp.Regexp, seen map[string]bool, dst *[]string, labels map[string]string) {
	if spec == nil || len(*dst) >= 20 {
		return
	}
	var texts []string
	if spec.Field == "*" {
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if s, ok := obj[k].(string); ok && s != "" {
				texts = append(texts, s)
			}
		}
	} else if s, ok := obj[spec.Field].(string); ok && s != "" {
		texts = append(texts, s)
	}
	patternLower := strings.ToLower(strings.TrimSpace(spec.Pattern))
	for _, txt := range texts {
		mdLabels := make(map[string]string)
		for _, m := range reMarkdownLink.FindAllStringSubmatch(txt, -1) {
			if len(m) == 3 {
				lbl := strings.TrimSpace(m[1])
				u := strings.TrimRight(m[2], `.,;:!?)"]'>`)
				if lbl != "" && u != "" && !strings.HasPrefix(lbl, "http") {
					mdLabels[u] = lbl
				}
			}
		}
		for _, raw := range reHTTPURL.FindAllString(txt, -1) {
			u := strings.TrimRight(raw, `.,;:!?)"]'>`)
			if u == "" || seen[u] {
				continue
			}
			if patternLower != "" && !strings.Contains(strings.ToLower(u), patternLower) {
				continue
			}
			if re != nil && !re.MatchString(u) {
				continue
			}
			seen[u] = true
			*dst = append(*dst, u)
			if labels != nil {
				if lbl, ok := mdLabels[u]; ok {
					labels[u] = lbl
				}
			}
			if len(*dst) >= 20 {
				return
			}
		}
	}
}

func decodePayloadMap(raw string) map[string]any {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return map[string]any{"raw": raw}
	}
	return obj
}

func parseUnaryBoolFilterValue(op string, val any) (bool, error) {
	if val == nil {
		return true, nil
	}
	switch v := val.(type) {
	case bool:
		return v, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "", "true":
			return true, nil
		case "false":
			return false, nil
		}
	}
	return false, fmt.Errorf("op %q expects a boolean value (true/false) or omitted", op)
}

func isFieldEmptyValue(val any, exists bool) bool {
	if !exists || val == nil {
		return true
	}
	if s, ok := val.(string); ok {
		return strings.TrimSpace(s) == ""
	}
	return false
}

func matchAllConditions(obj map[string]any, conds []FilterCondition, compiled map[int]*regexp.Regexp) bool {
	for i, c := range conds {
		val, exists := obj[c.Field]
		if c.Op == "exists" {
			wantPresent, err := parseUnaryBoolFilterValue("exists", c.Value)
			if err != nil {
				return false
			}
			if wantPresent == isFieldEmptyValue(val, exists) {
				return false
			}
			continue
		}
		if c.Op == "is_null" {
			wantNull, err := parseUnaryBoolFilterValue("is_null", c.Value)
			if err != nil {
				return false
			}
			if wantNull != isFieldEmptyValue(val, exists) {
				return false
			}
			continue
		}
		if !exists {
			if c.Op == "ne" {
				continue
			}
			return false
		}
		switch c.Op {
		case "eq":
			if compareValues(val, c.Value) != 0 {
				return false
			}
		case "ne":
			if compareValues(val, c.Value) == 0 {
				return false
			}
		case "gt":
			if compareValues(val, c.Value) <= 0 {
				return false
			}
		case "gte":
			if compareValues(val, c.Value) < 0 {
				return false
			}
		case "lt":
			if compareValues(val, c.Value) >= 0 {
				return false
			}
		case "lte":
			if compareValues(val, c.Value) > 0 {
				return false
			}
		case "contains":
			if !strings.Contains(stringifyValue(val), stringifyValue(c.Value)) {
				return false
			}
		case "icontains":
			if !strings.Contains(strings.ToLower(stringifyValue(val)), strings.ToLower(stringifyValue(c.Value))) {
				return false
			}
		case "prefix":
			if !strings.HasPrefix(stringifyValue(val), stringifyValue(c.Value)) {
				return false
			}
		case "suffix":
			if !strings.HasSuffix(stringifyValue(val), stringifyValue(c.Value)) {
				return false
			}
		case "regex":
			re := compiled[i]
			if re == nil || !re.MatchString(stringifyValue(val)) {
				return false
			}
		}
	}
	return true
}

func parseOrderBy(orderBy string) (string, bool) {
	s := strings.TrimSpace(orderBy)
	if s == "" {
		return "", false
	}
	if strings.HasPrefix(s, "-") {
		return strings.TrimSpace(s[1:]), true
	}
	parts := strings.Fields(s)
	if len(parts) == 1 {
		return parts[0], false
	}
	return parts[0], strings.EqualFold(parts[1], "desc")
}

func compareValues(a, b any) int {
	fa, oka := toFloat64(a)
	fb, okb := toFloat64(b)
	if oka && okb {
		if math.Abs(fa-fb) < 1e-12 {
			return 0
		}
		if fa < fb {
			return -1
		}
		return 1
	}
	return strings.Compare(stringifyValue(a), stringifyValue(b))
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		trimmed := strings.TrimSpace(x)
		if trimmed == "" {
			return 0, false
		}
		for _, sym := range []string{"£", "$", "€", "¥"} {
			if strings.HasPrefix(trimmed, sym) {
				trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, sym))
				break
			}
		}
		f, err := strconv.ParseFloat(trimmed, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func stringifyValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		if x {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprint(x)
	}
}

func projectRecord(obj map[string]any, q *RecordQuery, maxChars int) map[string]any {
	out := make(map[string]any, len(obj))
	if len(q.Fields) > 0 {
		for _, f := range q.Fields {
			if v, ok := obj[f]; ok {
				out[f] = truncateFieldValue(v, maxChars)
			}
		}
		return out
	}
	exclude := make(map[string]bool, len(q.ExcludeFields))
	for _, f := range q.ExcludeFields {
		exclude[f] = true
	}
	for k, v := range obj {
		if exclude[k] {
			continue
		}
		out[k] = truncateFieldValue(v, maxChars)
	}
	return out
}

func truncateFieldValue(v any, maxChars int) any {
	if maxChars <= 0 {
		return v
	}
	s, ok := v.(string)
	if !ok {
		return v
	}
	runes := []rune(s)
	if len(runes) <= maxChars {
		return s
	}
	return string(runes[:maxChars]) + "...(truncated; archived in snapshot)"
}
