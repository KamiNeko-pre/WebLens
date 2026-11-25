package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorelay/internal/contract"
	"gorelay/internal/pipeline"
	taskmodel "gorelay/internal/task"
)

type JobProgress struct {
	JobID        uint64           `json:"job_id"`
	SourceID     string           `json:"source_id"`
	Version      int              `json:"version"`
	Status       taskmodel.Status `json:"status"`
	Terminal     bool             `json:"terminal"`
	RecordsSaved int              `json:"records_saved"`
	FailureCode  string           `json:"failure_code,omitempty"`
	Error        string           `json:"error,omitempty"`
	ResultTool   string           `json:"result_tool,omitempty"`
}

func (s *Service) JobProgress(ctx context.Context, jobID uint64, wait time.Duration) (JobProgress, error) {
	var row taskmodel.CrawlTask
	query := s.DB.WithContext(ctx).Select("id, source_id, connector_version, status, records_saved, failure_code, last_error")
	if err := query.First(&row, jobID).Error; err != nil {
		return JobProgress{}, err
	}
	if err := s.authorizeJobVersion(ctx, row); err != nil {
		return JobProgress{}, err
	}
	if !row.Status.IsTerminal() && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return JobProgress{}, ctx.Err()
		case <-timer.C:
		case <-s.sharedTaskTerminalChan(jobID):
		}
		if err := query.First(&row, jobID).Error; err != nil {
			return JobProgress{}, err
		}
	}
	out := JobProgress{
		JobID: row.ID, SourceID: row.SourceID, Version: row.ConnectorVersion, Status: row.Status,
		Terminal: row.Status.IsTerminal(), RecordsSaved: row.RecordsSaved, FailureCode: row.FailureCode, Error: row.LastError,
	}
	if row.Status == taskmodel.StatusSucceeded {
		out.ResultTool = "gorelay_run_source"
	}
	return out, nil
}

func (s *Service) SourceViewQuery(ctx context.Context, sourceID string, version int, query pipeline.RecordQuery) (pipeline.RecordQuery, []string, error) {
	if version == 0 {
		if err := s.AuthorizeSource(ctx, sourceID); err != nil {
			return query, nil, err
		}
		var source Connector
		if err := s.DB.WithContext(ctx).Select("active_version").Take(&source, "source_id = ?", sourceID).Error; err != nil {
			return query, nil, err
		}
		version = source.ActiveVersion
	}
	var ver ConnectorVersion
	if err := s.DB.WithContext(ctx).Select("output_schema").Take(&ver, "source_id = ? AND version = ?", sourceID, version).Error; err != nil {
		return query, nil, err
	}
	var schema contract.OutputSchema
	if err := json.Unmarshal([]byte(ver.OutputSchema), &schema); err != nil {
		return query, nil, err
	}
	if len(query.Where) > 32 || len(query.Fields) > len(schema.Fields)+1 ||
		len(query.ExcludeFields) > 0 || query.GroupPrefix < 0 || query.GroupPrefix > 64 || query.ExtractURLs != nil {
		return query, nil, fmt.Errorf("invalid projection, group_prefix (0-64), or filter count")
	}
	if query.MaxFieldChars > pipeline.DefaultMaxFieldChars {
		return query, nil, fmt.Errorf("max_field_chars must not exceed %d", pipeline.DefaultMaxFieldChars)
	}
	if err := query.Validate(); err != nil {
		return query, nil, err
	}
	allowed := make([]string, 0, len(schema.Fields))
	for _, field := range schema.Fields {
		allowed = append(allowed, field.Name)
	}
	projectable := append(append([]string(nil), allowed...), "source_url")
	for _, filter := range query.Where {
		if !slices.Contains(projectable, filter.Field) || filter.Op == "prefix" || filter.Op == "suffix" {
			return query, nil, fmt.Errorf("unsupported filter %s on field %q", filter.Op, filter.Field)
		}
	}
	query.GroupBy = strings.TrimSpace(query.GroupBy)
	if query.GroupBy != "" && (!slices.Contains(projectable, query.GroupBy) || query.GroupBy == "count") {
		return query, nil, fmt.Errorf("invalid group_by field %q", query.GroupBy)
	}
	for _, field := range query.Fields {
		if !slices.Contains(projectable, field) {
			return query, nil, fmt.Errorf("unknown projected field %q", field)
		}
	}
	sortParts := strings.Fields(query.OrderBy)
	if len(sortParts) != 0 {
		field := strings.TrimPrefix(sortParts[0], "-")
		validField := slices.Contains(projectable, field)
		if query.GroupBy != "" {
			validField = field == "count" || field == query.GroupBy
		}
		if !validField || len(sortParts) > 2 ||
			(len(sortParts) == 2 && (strings.HasPrefix(sortParts[0], "-") ||
				(!strings.EqualFold(sortParts[1], "asc") && !strings.EqualFold(sortParts[1], "desc")))) {
			return query, nil, fmt.Errorf("invalid order_by %q", query.OrderBy)
		}
	}
	if len(query.Fields) != 0 {
		allowed = query.Fields
	}
	return query, allowed, nil
}

func (s *Service) ProjectJobView(ctx context.Context, progress JobProgress, query pipeline.RecordQuery) (pipeline.JobView, error) {
	if progress.Status != taskmodel.StatusSucceeded || progress.JobID == 0 {
		return pipeline.JobView{}, fmt.Errorf("job must be succeeded to read results")
	}
	query, columns, err := s.SourceViewQuery(ctx, progress.SourceID, progress.Version, query)
	if err != nil {
		return pipeline.JobView{}, err
	}
	return s.Pipeline.ProjectJobView(ctx, progress.SourceID, progress.JobID, query, columns)
}
