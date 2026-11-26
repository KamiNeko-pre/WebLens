package pipeline

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"maps"
	"sort"
	"strings"
	"unicode"
)

const maxStreamingViewRows = 100000

type JobView struct {
	Columns        []string
	Rows           []map[string]any
	RowCaptureRefs []string
	Matched        int
	CaptureRefs    []string
}

// ProjectJobView evaluates the same predicates for MCP results and downloads
// using keyset-paginated streaming batches so large jobs (>5,000 rows) can
// serve bounded slices, filtered views, and group-by aggregations safely.
func (s *Store) ProjectJobView(ctx context.Context, sourceID string, jobID uint64, query RecordQuery, columns []string) (JobView, error) {
	if err := query.Validate(); err != nil {
		return JobView{}, err
	}
	compiled, err := compileQueryRegexes(query.Where)
	if err != nil {
		return JobView{}, err
	}

	if query.GroupBy != "" {
		field := strings.TrimSpace(query.GroupBy)
		groups := make(map[string]int)
		var captureRefs []string
		seenCaptures := make(map[string]bool)
		_, hasMore, _, notice, unavailable, err := s.streamScopedRecords(ctx, sourceID, jobID, 0, 1000, maxStreamingViewRows, func(batch []SourceRecord) (bool, error) {
			for _, r := range batch {
				obj := decodePayloadMap(r.PayloadJSON)
				if !matchAllConditions(obj, query.Where, compiled) {
					continue
				}
				if ref := r.SnapshotRef; strings.HasPrefix(ref, "cap_") && !seenCaptures[ref] && len(captureRefs) < 20 {
					seenCaptures[ref] = true
					captureRefs = append(captureRefs, ref)
				}
				key := stringifyValue(obj[field])
				if key == "" {
					key = "(empty)"
				}
				if query.GroupPrefix > 0 {
					runes := []rune(key)
					key = string(runes[:min(len(runes), query.GroupPrefix)])
				}
				groups[key]++
			}
			return false, nil
		})
		if err != nil {
			return JobView{}, err
		}
		if unavailable {
			return JobView{}, fmt.Errorf("%s", notice)
		}
		if hasMore {
			return JobView{}, fmt.Errorf("job exceeds the %d-row group_by view bound; narrow with filter or export via /export?after_id=", maxStreamingViewRows)
		}
		columns = []string{query.GroupBy, "count"}
		grouped := make([]decodedRecord, 0, len(groups))
		for group, count := range groups {
			grouped = append(grouped, decodedRecord{obj: map[string]any{query.GroupBy: group, "count": count}})
		}
		sort.Slice(grouped, func(i, j int) bool {
			ci, cj := grouped[i].obj["count"].(int), grouped[j].obj["count"].(int)
			if ci != cj {
				return ci > cj
			}
			return grouped[i].obj[query.GroupBy].(string) < grouped[j].obj[query.GroupBy].(string)
		})
		if strings.TrimSpace(query.OrderBy) != "" {
			sortRecordQuery(grouped, &query)
		}
		totalMatched := len(grouped)
		if query.Limit > 0 {
			grouped = grouped[:min(len(grouped), query.Limit)]
		}
		rows := make([]map[string]any, len(grouped))
		for i, record := range grouped {
			row := make(map[string]any, len(columns))
			for _, col := range columns {
				row[col] = record.obj[col]
			}
			rows[i] = row
		}
		return JobView{Columns: columns, Rows: rows, Matched: totalMatched, CaptureRefs: captureRefs}, nil
	}

	canShortCircuit := strings.TrimSpace(query.OrderBy) == "" && query.Limit > 0
	batchSize := 1000
	var matched []decodedRecord
	totalMatched := 0
	_, hasMore, _, notice, unavailable, err := s.streamScopedRecords(ctx, sourceID, jobID, 0, batchSize, maxStreamingViewRows, func(batch []SourceRecord) (bool, error) {
		if canShortCircuit && len(query.Where) == 0 && len(matched) >= query.Limit {
			totalMatched += len(batch)
			return false, nil
		}
		for _, r := range batch {
			if canShortCircuit && len(query.Where) == 0 && len(matched) >= query.Limit {
				totalMatched++
				continue
			}
			obj := decodePayloadMap(r.PayloadJSON)
			if !matchAllConditions(obj, query.Where, compiled) {
				continue
			}
			totalMatched++
			if !canShortCircuit || len(matched) < query.Limit {
				matched = append(matched, decodedRecord{row: r, obj: obj})
			}
		}
		return false, nil
	})
	if err != nil {
		return JobView{}, err
	}
	if unavailable {
		return JobView{}, fmt.Errorf("%s", notice)
	}
	if hasMore && !canShortCircuit {
		return JobView{}, fmt.Errorf("job exceeds the %d-row view bound; pass limit without order_by, narrow with filter, or download via /export?after_id=", maxStreamingViewRows)
	}
	if hasMore && canShortCircuit && len(query.Where) == 0 {
		if scope, scopeErr := s.scopedRecordsQuery(ctx, sourceID, jobID); scopeErr == nil && !scope.Unreconstruct {
			var exactTotal int64
			if countErr := scope.Query.Count(&exactTotal).Error; countErr == nil && int(exactTotal) > totalMatched {
				totalMatched = int(exactTotal)
			}
		}
	}

	sortRecordQuery(matched, &query)
	if query.Limit > 0 {
		matched = matched[:min(len(matched), query.Limit)]
	}
	outColumns := append([]string(nil), columns...)
	if query.IncludeProvenance {
		hasCapCol, hasURLCol := false, false
		for _, col := range outColumns {
			if col == "_capture_ref" {
				hasCapCol = true
			} else if col == "_source_url" {
				hasURLCol = true
			}
		}
		if !hasCapCol {
			outColumns = append(outColumns, "_capture_ref")
		}
		if !hasURLCol {
			outColumns = append(outColumns, "_source_url")
		}
	}
	rows := make([]map[string]any, len(matched))
	rowCaptureRefs := make([]string, len(matched))
	var captureRefs []string
	seenCaptures := make(map[string]bool)
	for i, record := range matched {
		row := make(map[string]any, len(outColumns))
		for _, col := range columns {
			if col == "source_url" {
				if v, ok := record.obj["source_url"]; ok && strings.TrimSpace(stringifyValue(v)) != "" {
					row[col] = v
				} else {
					row[col] = record.row.SourceURL
				}
				continue
			}
			row[col] = record.obj[col]
		}
		ref := record.row.SnapshotRef
		if strings.HasPrefix(ref, "cap_") {
			rowCaptureRefs[i] = ref
			if !seenCaptures[ref] && len(captureRefs) < 20 {
				seenCaptures[ref] = true
				captureRefs = append(captureRefs, ref)
			}
		}
		if query.IncludeProvenance {
			row["_capture_ref"] = ref
			srcURL := record.row.SourceURL
			if srcURL == "" {
				if v, ok := record.obj["source_url"].(string); ok {
					srcURL = v
				}
			}
			row["_source_url"] = srcURL
		}
		rows[i] = row
	}
	return JobView{Columns: outColumns, Rows: rows, RowCaptureRefs: rowCaptureRefs, Matched: totalMatched, CaptureRefs: captureRefs}, nil
}

// Preview bounds each field before it enters the MCP response and attaches
// per-row _capture_ref provenance for non-grouped rows when available.
func (v JobView) Preview(start, end, maxChars int) []map[string]any {
	if maxChars == 0 {
		maxChars = DefaultQueryFieldChars
	}
	rows := make([]map[string]any, 0, end-start)
	for i := start; i < end; i++ {
		out := maps.Clone(v.Rows[i])
		for field, value := range out {
			out[field] = truncateFieldValue(value, maxChars)
		}
		if i < len(v.RowCaptureRefs) && v.RowCaptureRefs[i] != "" {
			if _, exists := out["_capture_ref"]; !exists {
				out["_capture_ref"] = v.RowCaptureRefs[i]
			}
		}
		rows = append(rows, out)
	}
	return rows
}

func (v JobView) Markdown(rows []map[string]any) string {
	var b strings.Builder
	line := make([]string, len(v.Columns))
	for i, col := range v.Columns {
		line[i] = markdownJobCell(col)
	}
	write := func() { b.WriteString("| " + strings.Join(line, " | ") + " |\n") }
	write()
	for i := range line {
		line[i] = "---"
	}
	write()
	for _, row := range rows {
		for i, col := range v.Columns {
			line[i] = markdownJobCell(stringifyValue(row[col]))
		}
		write()
	}
	return b.String()
}

func markdownJobCell(text string) string {
	return strings.NewReplacer("\r", " ", "\n", " ", "|", "\\|").Replace(text)
}

func (v JobView) CSV() (string, error) {
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	line := make([]string, len(v.Columns))
	for i, col := range v.Columns {
		line[i] = csvCell(col)
	}
	if err := w.Write(line); err != nil {
		return "", err
	}
	for _, row := range v.Rows {
		for i, col := range v.Columns {
			line[i] = csvCell(stringifyValue(row[col]))
		}
		if err := w.Write(line); err != nil {
			return "", err
		}
	}
	w.Flush()
	return b.String(), w.Error()
}

func csvCell(text string) string {
	trimmed := strings.TrimLeftFunc(text, unicode.IsSpace)
	if len(trimmed) > 0 && strings.ContainsRune("=+-@", rune(trimmed[0])) {
		return "'" + text
	}
	return text
}
