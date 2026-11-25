package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

const (
	defaultMaxExportRows = 100000
	exportBatchSize      = 2000
)

type ExportOptions struct {
	AfterID uint64
	Limit   int
}

type ExportResult struct {
	ContentType  string
	Body         string
	ExportedRows int
	TotalRows    int64
	Truncated    bool
	NextAfterID  uint64
}

// ExportRecords renders stored cleaned records as JSON, CSV, or Markdown directly
// from MySQL without passing bulk raw data through any LLM context window.
func (s *Store) ExportRecords(ctx context.Context, sourceID string, jobID uint64, format string) (string, string, error) {
	res, err := s.ExportRecordsWithOptions(ctx, sourceID, jobID, format, ExportOptions{})
	if err != nil {
		return "", "", err
	}
	return res.ContentType, res.Body, nil
}

// ExportRecordsWithOptions streams records in keyset-paginated batches beyond 5,000 rows
// and returns explicit truncation + next_after_id continuation metadata if capped.
func (s *Store) ExportRecordsWithOptions(ctx context.Context, sourceID string, jobID uint64, format string, opts ExportOptions) (ExportResult, error) {
	if strings.TrimSpace(sourceID) == "" && jobID == 0 {
		return ExportResult{}, fmt.Errorf("source_id or job_id is required for export")
	}
	limit := opts.Limit
	if limit <= 0 || limit > defaultMaxExportRows {
		limit = defaultMaxExportRows
	}

	var decoded []map[string]any
	fieldSet := make(map[string]bool)
	hasUnmatched := false
	_, hasMore, lastID, notice, unavailable, err := s.streamScopedRecords(ctx, sourceID, jobID, opts.AfterID, exportBatchSize, limit, func(batch []SourceRecord) (bool, error) {
		for _, r := range batch {
			obj := decodePayloadMap(r.PayloadJSON)
			for k := range obj {
				fieldSet[k] = true
			}
			if r.SnapshotRef != "" {
				obj["_snapshot_ref"] = r.SnapshotRef
			} else if r.Provenance == "unmatched" {
				obj["_provenance"] = "unmatched"
				hasUnmatched = true
			}
			decoded = append(decoded, obj)
		}
		return false, nil
	})
	if err != nil {
		return ExportResult{}, err
	}
	if unavailable {
		return ExportResult{}, fmt.Errorf("%s", notice)
	}
	if decoded == nil {
		decoded = []map[string]any{}
	}

	totalRows := int64(len(decoded))
	var nextAfterID uint64
	if hasMore {
		nextAfterID = lastID
		if countScope, cerr := s.scopedRecordsQuery(ctx, sourceID, jobID); cerr == nil && !countScope.Unreconstruct {
			_ = countScope.Query.Count(&totalRows).Error
		}
	}

	columns := make([]string, 0, len(fieldSet)+2)
	for k := range fieldSet {
		columns = append(columns, k)
	}
	sort.Strings(columns)
	if len(decoded) > 0 {
		columns = append(columns, "_snapshot_ref")
		if hasUnmatched {
			columns = append(columns, "_provenance")
		}
	}

	res := ExportResult{
		ExportedRows: len(decoded),
		TotalRows:    totalRows,
		Truncated:    hasMore,
		NextAfterID:  nextAfterID,
	}
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "json":
		payload := map[string]any{
			"source_id": sourceID,
			"job_id":    jobID,
			"total":     len(decoded),
			"records":   decoded,
		}
		if hasMore {
			payload["truncated"] = true
			payload["next_after_id"] = nextAfterID
			payload["total_available"] = totalRows
		}
		raw, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			return ExportResult{}, err
		}
		res.ContentType = "application/json; charset=utf-8"
		res.Body = string(raw)
		return res, nil
	case "csv":
		body, err := (JobView{Columns: columns, Rows: decoded}).CSV()
		if err != nil {
			return ExportResult{}, err
		}
		res.ContentType = "text/csv; charset=utf-8"
		res.Body = body
		return res, nil
	case "md", "markdown":
		var b strings.Builder
		if len(decoded) == 0 {
			b.WriteString("_(no records)_")
			res.ContentType = "text/markdown; charset=utf-8"
			res.Body = b.String()
			return res, nil
		}
		b.WriteString("| " + strings.Join(columns, " | ") + " |\n")
		seps := make([]string, len(columns))
		for i := range seps {
			seps[i] = "---"
		}
		b.WriteString("| " + strings.Join(seps, " | ") + " |\n")
		for _, obj := range decoded {
			cells := make([]string, len(columns))
			for i, col := range columns {
				cell := strings.ReplaceAll(stringifyValue(obj[col]), "\n", " ")
				cell = strings.ReplaceAll(cell, "|", "\\|")
				if len(cell) > 160 {
					cell = cell[:160] + "..."
				}
				cells[i] = cell
			}
			b.WriteString("| " + strings.Join(cells, " | ") + " |\n")
		}
		res.ContentType = "text/markdown; charset=utf-8"
		res.Body = b.String()
		return res, nil
	default:
		return ExportResult{}, fmt.Errorf("unsupported export format %q (use json, csv, or md)", format)
	}
}

func buildExportURLs(baseURL, sourceID string, jobID uint64) map[string]string {
	prefix := strings.TrimRight(baseURL, "/")
	var basePath string
	if jobID > 0 {
		basePath = prefix + "/api/v1/jobs/" + strconv.FormatUint(jobID, 10) + "/export"
	} else if strings.TrimSpace(sourceID) != "" {
		basePath = prefix + "/api/v1/sources/" + url.PathEscape(sourceID) + "/export"
	} else {
		return nil
	}
	return map[string]string{
		"json": basePath + "?format=json",
		"csv":  basePath + "?format=csv",
		"md":   basePath + "?format=md",
	}
}
