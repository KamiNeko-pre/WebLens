package mcpserver

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// MCPTraceEntry records structured observability telemetry for one MCP tools/call RPC.
type MCPTraceEntry struct {
	TraceID       string    `json:"trace_id"`
	Tool          string    `json:"tool"`
	SourceID      string    `json:"source_id,omitempty"`
	JobID         uint64    `json:"job_id,omitempty"`
	HitType       string    `json:"hit_type,omitempty"`
	Status        string    `json:"status,omitempty"`
	IsError       bool      `json:"is_error"`
	ErrorCode     string    `json:"error_code,omitempty"`
	RequestBytes  int       `json:"request_bytes"`
	ResponseBytes int       `json:"response_bytes"`
	Truncated     bool      `json:"truncated,omitempty"`
	LatencyMS     int64     `json:"latency_ms"`
	CreatedAt     time.Time `json:"created_at"`
}

// TraceSummary aggregates recent MCP tool calls for dashboards and regression checks.
type TraceSummary struct {
	TotalCalls       int64            `json:"total_calls"`
	ErrorCalls       int64            `json:"error_calls"`
	ErrorRatePct     float64          `json:"error_rate_pct"`
	CacheHits        int64            `json:"cache_hits"`
	CacheHitRatePct  float64          `json:"cache_hit_rate_pct"`
	P50LatencyMS     int64            `json:"p50_latency_ms"`
	P95LatencyMS     int64            `json:"p95_latency_ms"`
	AvgResponseBytes int64            `json:"avg_response_bytes"`
	MaxResponseBytes int              `json:"max_response_bytes"`
	ByTool           map[string]int64 `json:"by_tool"`
	ByErrorCode      map[string]int64 `json:"by_error_code,omitempty"`
}

// TraceStore is a bounded, lock-light in-memory ring buffer capturing MCP tool traces
// with sub-microsecond hot-path overhead and zero database write contention.
type TraceStore struct {
	mu      sync.RWMutex
	cap     int
	entries []MCPTraceEntry
	next    int
	full    bool
	seq     atomic.Uint64
}

func NewTraceStore(capacity int) *TraceStore {
	if capacity <= 0 {
		capacity = 512
	}
	return &TraceStore{
		cap:     capacity,
		entries: make([]MCPTraceEntry, capacity),
	}
}

func (s *TraceStore) Reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	for i := range s.entries {
		s.entries[i] = MCPTraceEntry{}
	}
	s.next = 0
	s.full = false
	s.mu.Unlock()
}

func (s *TraceStore) Record(entry MCPTraceEntry) {
	if s == nil {
		return
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	}
	if entry.TraceID == "" {
		id := s.seq.Add(1)
		entry.TraceID = fmt.Sprintf("tr-%d-%d", entry.CreatedAt.Unix(), id)
	}
	s.mu.Lock()
	s.entries[s.next] = entry
	s.next = (s.next + 1) % s.cap
	if s.next == 0 {
		s.full = true
	}
	s.mu.Unlock()
}

// Snapshot returns up to limit most recent trace entries (newest first).
func (s *TraceStore) Snapshot(limit int) []MCPTraceEntry {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	count := s.next
	if s.full {
		count = s.cap
	}
	if count == 0 {
		s.mu.RUnlock()
		return []MCPTraceEntry{}
	}
	if limit <= 0 || limit > count {
		limit = count
	}
	out := make([]MCPTraceEntry, 0, limit)
	for i := 0; i < limit; i++ {
		idx := (s.next - 1 - i + s.cap) % s.cap
		out = append(out, s.entries[idx])
	}
	s.mu.RUnlock()
	return out
}

// FindByTraceID returns matching trace entries in chronological order.
func (s *TraceStore) FindByTraceID(traceID string) []MCPTraceEntry {
	if s == nil || traceID == "" {
		return []MCPTraceEntry{}
	}
	entries := s.Snapshot(0)
	var matched []MCPTraceEntry
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].TraceID == traceID {
			matched = append(matched, entries[i])
		}
	}
	if matched == nil {
		return []MCPTraceEntry{}
	}
	return matched
}

func (s *TraceStore) Summary() TraceSummary {
	entries := s.Snapshot(0)
	sum := TraceSummary{
		TotalCalls: int64(len(entries)),
		ByTool:     make(map[string]int64),
	}
	if len(entries) == 0 {
		return sum
	}
	lats := make([]int64, 0, len(entries))
	var totalRespBytes int64
	errCodes := make(map[string]int64)
	for _, e := range entries {
		sum.ByTool[e.Tool]++
		lats = append(lats, e.LatencyMS)
		totalRespBytes += int64(e.ResponseBytes)
		if e.ResponseBytes > sum.MaxResponseBytes {
			sum.MaxResponseBytes = e.ResponseBytes
		}
		if e.IsError {
			sum.ErrorCalls++
			if e.ErrorCode != "" {
				errCodes[e.ErrorCode]++
			}
		}
		if e.HitType == "cache_hit" || e.Status == "cache_hit" {
			sum.CacheHits++
		}
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	sum.P50LatencyMS = lats[(len(lats)-1)*50/100]
	sum.P95LatencyMS = lats[(len(lats)-1)*95/100]
	sum.AvgResponseBytes = totalRespBytes / int64(len(entries))
	sum.ErrorRatePct = float64(int(float64(sum.ErrorCalls)*10000/float64(len(entries))+0.5)) / 100.0
	sum.CacheHitRatePct = float64(int(float64(sum.CacheHits)*10000/float64(len(entries))+0.5)) / 100.0
	if len(errCodes) > 0 {
		sum.ByErrorCode = errCodes
	}
	return sum
}

func extractTraceMetadata(argsRaw []byte, replyRaw []byte) (sourceID string, jobID uint64, hitType, status, errCode string, truncated bool) {
	if len(argsRaw) > 0 {
		var argMap struct {
			SourceID string `json:"source_id"`
			JobID    uint64 `json:"job_id"`
		}
		if json.Unmarshal(argsRaw, &argMap) == nil {
			sourceID = argMap.SourceID
			jobID = argMap.JobID
		}
	}
	if len(replyRaw) == 0 {
		return
	}
	var env struct {
		Data *struct {
			SourceID string `json:"source_id"`
			JobID    uint64 `json:"job_id"`
			HitType  string `json:"hit_type"`
			Status   string `json:"status"`
			Data     *struct {
				TruncatedToBudget bool `json:"truncated_to_budget"`
			} `json:"data"`
		} `json:"data"`
		Error *struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(replyRaw, &env) == nil {
		if env.Data != nil {
			if sourceID == "" {
				sourceID = env.Data.SourceID
			}
			if env.Data.JobID > 0 {
				jobID = env.Data.JobID
			}
			hitType = env.Data.HitType
			status = env.Data.Status
			if env.Data.Data != nil {
				truncated = env.Data.Data.TruncatedToBudget
			}
		}
		if env.Error != nil {
			errCode = env.Error.Code
		}
	}
	return
}
