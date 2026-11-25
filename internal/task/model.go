package task

import "time"

// CrawlTask records one accepted connector execution job. MySQL is the source
// of truth while Redis Streams transports only the task ID.
type CrawlTask struct {
	ID                uint64     `json:"id" gorm:"primaryKey;autoIncrement"`
	RequestKey        string     `json:"request_key" gorm:"type:varchar(128);not null;uniqueIndex"`
	TraceID           string     `json:"trace_id,omitempty" gorm:"size:64;index"`
	URL               string     `json:"url" gorm:"type:text;not null"`
	SourceID          string     `json:"source_id,omitempty" gorm:"size:64;index"`
	ConnectorVersion  int        `json:"connector_version,omitempty"`
	Executor          string     `json:"executor,omitempty" gorm:"size:32"`
	ActiveDedupKey    string     `json:"active_dedup_key,omitempty" gorm:"size:128;index"`
	InflightDedupKey  *string    `json:"-" gorm:"size:128;uniqueIndex:idx_crawl_task_inflight_dedup"`
	ParamsJSON        string     `json:"params_json,omitempty" gorm:"type:longtext"`
	CheckpointJSON    string     `json:"checkpoint_json,omitempty" gorm:"type:longtext"`
	HitType           string     `json:"hit_type,omitempty" gorm:"size:32"`
	HitsTracked       bool       `json:"hits_tracked" gorm:"not null;default:false"`
	RecordsSaved      int        `json:"records_saved" gorm:"not null;default:0"`
	LatencyMS         int64      `json:"latency_ms" gorm:"not null;default:0"`
	Cancelled         bool       `json:"cancelled" gorm:"not null;default:false"`
	ExecutionDeadline *time.Time `json:"execution_deadline,omitempty"`
	Status            Status     `json:"status" gorm:"type:varchar(20);not null;index;index:idx_task_queue_scan,priority:1"`
	RetryCount        int        `json:"retry_count" gorm:"not null;default:0"`
	DispatchAttempt   uint32     `json:"dispatch_attempt" gorm:"not null;default:1"`
	RunToken          string     `json:"-" gorm:"type:varchar(32);not null;default:''"`
	LeaseUntil        *time.Time `json:"lease_until,omitempty" gorm:"index"`
	FailureCode       string     `json:"failure_code,omitempty" gorm:"type:varchar(64)"`
	LastError         string     `json:"last_error,omitempty" gorm:"type:text"`
	QueuedAt          *time.Time `json:"queued_at,omitempty" gorm:"index:idx_task_queue_scan,priority:2"`
	StartedAt         *time.Time `json:"started_at,omitempty"`
	FinishedAt        *time.Time `json:"finished_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}
