package handler

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorelay/internal/connector"
	"gorelay/internal/contract"
	"gorelay/internal/mcpserver"
	"gorelay/internal/pipeline"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
)

type V2Handler struct {
	Service *connector.Service
	Tracer  *mcpserver.TraceStore
}

func (h V2Handler) db() *gorm.DB {
	if repository.DB != nil {
		return repository.DB
	}
	if h.Service != nil {
		return h.Service.DB
	}
	return nil
}

func (h V2Handler) ListConnectors(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	page, err := h.Service.ListSources(c.Request.Context(), connector.ListSourcesInput{
		Domain:   c.Query("domain"),
		Keyword:  c.Query("keyword"),
		Kind:     c.Query("kind"),
		Cursor:   c.Query("cursor"),
		PageSize: 50,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, page)
}

func (h V2Handler) MetricsSummary(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	type row struct {
		HitType      string  `json:"hit_type"`
		Runs         int64   `json:"runs"`
		AvgLatencyMS float64 `json:"avg_latency_ms"`
		TotalSaved   int64   `json:"total_saved"`
		DriftCount   int64   `json:"drift_count"`
	}
	var grouped []row
	err := h.Service.DB.WithContext(c.Request.Context()).
		Model(&connector.ExecutionMetric{}).
		Select("hit_type, COUNT(*) AS runs, AVG(latency_ms) AS avg_latency_ms, SUM(saved_rows) AS total_saved, SUM(CASE WHEN drift_detected THEN 1 ELSE 0 END) AS drift_count").
		Group("hit_type").
		Scan(&grouped).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	var connectorTotal int64
	_ = h.Service.DB.WithContext(c.Request.Context()).Model(&connector.Connector{}).Count(&connectorTotal).Error
	var degradedTotal int64
	_ = h.Service.DB.WithContext(c.Request.Context()).Model(&connector.Connector{}).Where("status = ?", connector.StatusDegraded).Count(&degradedTotal).Error

	type canaryCount struct {
		Status string `json:"status"`
		Count  int64  `json:"count"`
	}
	var canaryRows []canaryCount
	_ = h.Service.DB.WithContext(c.Request.Context()).
		Model(&connector.CanaryCheckRun{}).
		Select("status, COUNT(*) AS count").
		Where("checked_at >= ?", time.Now().UTC().Add(-24*time.Hour)).
		Group("status").
		Scan(&canaryRows).Error
	canarySummary := map[string]int64{}
	for _, cr := range canaryRows {
		canarySummary[cr.Status] = cr.Count
	}

	c.JSON(http.StatusOK, gin.H{
		"connectors_total":    connectorTotal,
		"connectors_degraded": degradedTotal,
		"by_hit_type":         grouped,
		"canary_24h":          canarySummary,
	})
}

func (h V2Handler) ListCanaryRuns(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	limit := 50
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}
	runs, err := h.Service.ListCanaryRuns(c.Request.Context(), c.Query("source_id"), limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"runs": runs})
}

func (h V2Handler) ListDriftEvents(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	var events []connector.DriftEvent
	if err := h.Service.DB.WithContext(c.Request.Context()).Order("id DESC").Limit(50).Find(&events).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"events": events})
}

func (h V2Handler) GetJob(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	jobID, err := strconv.ParseUint(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || jobID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid job id"})
		return
	}
	res, err := h.Service.BuildJobResponse(c.Request.Context(), jobID, c.Query("cursor"), "")
	if err != nil {
		resourceError(c, http.StatusNotFound, err)
		return
	}
	var events []taskmodel.TaskEvent
	_ = h.Service.DB.WithContext(c.Request.Context()).Where("task_id = ?", jobID).Order("id ASC").Limit(50).Find(&events).Error
	c.JSON(http.StatusOK, gin.H{"job": res, "events": events})
}

func (h V2Handler) ReadEvidence(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	ref := strings.TrimSpace(c.Query("ref"))
	query := strings.TrimSpace(c.Query("query"))
	if strings.HasPrefix(ref, "cap_") {
		page, err := h.Service.CaptureEvidence(c.Request.Context(), connector.CaptureEvidenceInput{
			CaptureRefs: []string{ref}, Query: query, AuthProfile: c.Query("auth_profile"),
		})
		if err != nil {
			resourceError(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, page)
		return
	}
	rawSources := strings.TrimSpace(c.Query("source_ids"))
	var sourceIDs []string
	if rawSources != "" {
		for _, part := range strings.Split(rawSources, ",") {
			if p := strings.TrimSpace(part); p != "" {
				sourceIDs = append(sourceIDs, p)
			}
		}
	}
	if _, limited := contract.CallerFromContext(c.Request.Context()); limited {
		if ref != "" {
			resourceError(c, http.StatusForbidden, contract.ErrForbidden)
			return
		}
		page, err := h.Service.CaptureEvidence(c.Request.Context(), connector.CaptureEvidenceInput{
			Query: query, SourceIDs: sourceIDs, AuthProfile: c.Query("auth_profile"),
		})
		if err != nil {
			resourceError(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, page)
		return
	}
	page, err := h.Service.Pipeline.SearchEvidence(c.Request.Context(), sourceIDs, query, ref, c.Query("cursor"), 10, "")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, page)
}

func parseExportOptions(c *gin.Context) (pipeline.ExportOptions, error) {
	var opts pipeline.ExportOptions
	if raw := strings.TrimSpace(c.Query("after_id")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return opts, errors.New("invalid after_id")
		}
		opts.AfterID = v
	}
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			return opts, errors.New("limit must be a positive integer")
		}
		opts.Limit = v
	}
	return opts, nil
}

func writeExportHeaders(c *gin.Context, res pipeline.ExportResult) {
	c.Header("X-GoRelay-Exported-Rows", strconv.Itoa(res.ExportedRows))
	if res.Truncated {
		c.Header("X-GoRelay-Truncated", "true")
		c.Header("X-GoRelay-Next-After-ID", strconv.FormatUint(res.NextAfterID, 10))
		c.Header("X-GoRelay-Total-Rows", strconv.FormatInt(res.TotalRows, 10))
		q := c.Request.URL.Query()
		q.Set("after_id", strconv.FormatUint(res.NextAfterID, 10))
		c.Header("Link", "<"+c.Request.URL.Path+"?"+q.Encode()+">; rel=\"next\"")
	} else {
		c.Header("X-GoRelay-Truncated", "false")
	}
}

func (h V2Handler) ExportSource(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	sourceID := strings.TrimSpace(c.Param("id"))
	if sourceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "source id is required"})
		return
	}
	if err := h.Service.AuthorizeSource(c.Request.Context(), sourceID); err != nil {
		resourceError(c, http.StatusInternalServerError, err)
		return
	}
	opts, err := parseExportOptions(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	format := c.DefaultQuery("format", "json")
	res, err := h.Service.Pipeline.ExportRecordsWithOptions(c.Request.Context(), sourceID, 0, format, opts)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	writeExportHeaders(c, res)
	c.Data(http.StatusOK, res.ContentType, []byte(res.Body))
}

func (h V2Handler) ExportJob(c *gin.Context) {
	if h.Service == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "connector service unavailable"})
		return
	}
	jobID, err := strconv.ParseUint(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || jobID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid job id"})
		return
	}
	if err := h.Service.AuthorizeJob(c.Request.Context(), jobID); err != nil {
		resourceError(c, http.StatusNotFound, err)
		return
	}
	format := c.DefaultQuery("format", "json")
	if encoded := c.Query("view"); encoded != "" {
		h.exportJobView(c, jobID, format, encoded)
		return
	}
	opts, err := parseExportOptions(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := h.Service.Pipeline.ExportRecordsWithOptions(c.Request.Context(), "", jobID, format, opts)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	writeExportHeaders(c, res)
	c.Data(http.StatusOK, res.ContentType, []byte(res.Body))
}

func resourceError(c *gin.Context, fallback int, err error) {
	if errors.Is(err, contract.ErrForbidden) {
		fallback = http.StatusForbidden
	}
	c.JSON(fallback, gin.H{"error": err.Error()})
}

func (h V2Handler) exportJobView(c *gin.Context, jobID uint64, format, encoded string) {
	if format != "csv" || len(encoded) > base64.RawURLEncoding.EncodedLen(4096) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid csv view definition"})
		return
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || !json.Valid(raw) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid csv view definition"})
		return
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	d.DisallowUnknownFields()
	var query pipeline.RecordQuery
	if err := d.Decode(&query); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid csv view fields"})
		return
	}
	ctx := c.Request.Context()
	job, err := h.Service.JobProgress(ctx, jobID, 0)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		return
	}
	view, err := h.Service.ProjectJobView(ctx, job, query)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	body, err := view.CSV()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode csv"})
		return
	}
	c.Header("Content-Disposition", "attachment; filename=gorelay-job-"+strconv.FormatUint(jobID, 10)+".csv")
	c.Data(http.StatusOK, "text/csv; charset=utf-8", []byte(body))
}

func (h V2Handler) ListTraces(c *gin.Context) {
	if h.Tracer == nil {
		c.JSON(http.StatusOK, gin.H{"summary": mcpserver.TraceSummary{ByTool: map[string]int64{}}, "entries": []mcpserver.MCPTraceEntry{}})
		return
	}
	limit := 50
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"summary": h.Tracer.Summary(),
		"entries": h.Tracer.Snapshot(limit),
	})
}

type traceJobBreakdown struct {
	JobID         uint64                `json:"job_id"`
	SourceID      string                `json:"source_id,omitempty"`
	TraceID       string                `json:"trace_id,omitempty"`
	Status        taskmodel.Status      `json:"status"`
	HitType       string                `json:"hit_type,omitempty"`
	LatencyMS     int64                 `json:"latency_ms"`
	OutboxQueueMS *int64                `json:"outbox_queue_ms,omitempty"`
	WorkerExecMS  *int64                `json:"worker_exec_ms,omitempty"`
	Events        []taskmodel.TaskEvent `json:"events"`
}

func (h V2Handler) GetTrace(c *gin.Context) {
	traceID := contract.NormalizeTraceID(c.Param("trace_id"))
	if traceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid trace_id"})
		return
	}
	db := h.db()
	if h.Tracer == nil && db == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "trace store and database unavailable"})
		return
	}
	mcpCalls := []mcpserver.MCPTraceEntry{}
	if h.Tracer != nil {
		mcpCalls = h.Tracer.FindByTraceID(traceID)
	}
	jobIDSet := make(map[uint64]struct{}, len(mcpCalls))
	for _, call := range mcpCalls {
		if call.JobID > 0 {
			jobIDSet[call.JobID] = struct{}{}
		}
	}

	var tasks []taskmodel.CrawlTask
	if db != nil {
		var ids []uint64
		for id := range jobIDSet {
			ids = append(ids, id)
		}
		q := db.WithContext(c.Request.Context()).Model(&taskmodel.CrawlTask{})
		if len(ids) > 0 {
			q = q.Where("trace_id = ? OR id IN ?", traceID, ids)
		} else {
			q = q.Where("trace_id = ?", traceID)
		}
		_ = q.Order("id ASC").Limit(20).Find(&tasks).Error
	}
	if len(mcpCalls) == 0 && len(tasks) == 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "trace not found"})
		return
	}

	jobs := make([]traceJobBreakdown, 0, len(tasks))
	if db != nil && len(tasks) > 0 {
		taskIDs := make([]uint64, len(tasks))
		for i, t := range tasks {
			taskIDs[i] = t.ID
		}
		outboxByTask := make(map[uint64]taskmodel.TaskOutbox, len(taskIDs))
		var outboxes []taskmodel.TaskOutbox
		if db.WithContext(c.Request.Context()).Where("task_id IN ?", taskIDs).Order("dispatch_attempt ASC").Find(&outboxes).Error == nil {
			for _, ob := range outboxes {
				outboxByTask[ob.TaskID] = ob
			}
		}
		eventsByTask := make(map[uint64][]taskmodel.TaskEvent, len(taskIDs))
		var events []taskmodel.TaskEvent
		if db.WithContext(c.Request.Context()).Where("task_id IN ?", taskIDs).Order("id ASC").Find(&events).Error == nil {
			for _, ev := range events {
				eventsByTask[ev.TaskID] = append(eventsByTask[ev.TaskID], ev)
			}
		}
		for _, t := range tasks {
			item := traceJobBreakdown{
				JobID:     t.ID,
				SourceID:  t.SourceID,
				TraceID:   t.TraceID,
				Status:    t.Status,
				HitType:   t.HitType,
				LatencyMS: t.LatencyMS,
				Events:    eventsByTask[t.ID],
			}
			if item.Events == nil {
				item.Events = []taskmodel.TaskEvent{}
			}
			if ob, ok := outboxByTask[t.ID]; ok && ob.PublishedAt != nil {
				qms := ob.PublishedAt.Sub(ob.CreatedAt).Milliseconds()
				item.OutboxQueueMS = &qms
			}
			if t.StartedAt != nil && t.FinishedAt != nil {
				ems := t.FinishedAt.Sub(*t.StartedAt).Milliseconds()
				item.WorkerExecMS = &ems
			}
			jobs = append(jobs, item)
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"trace_id":  traceID,
		"mcp_calls": mcpCalls,
		"jobs":      jobs,
	})
}
