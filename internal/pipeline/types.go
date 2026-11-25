package pipeline

import (
	"errors"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
)

const (
	DefaultMCPResponseMaxBytes   = 16 * 1024
	DefaultMCPSafetyMaxBytes     = 8 * 1024
	DefaultMCPQueryMaxBytes      = DefaultMCPSafetyMaxBytes
	DefaultMCPMultiQueryMaxBytes = DefaultMCPSafetyMaxBytes
	MaxMCPMultiQueries           = 4
	DefaultMCPPageSize           = 100
	DefaultReceiptSampleRows     = 2
	DefaultReceiptFieldChars     = 120
	DefaultQueryFieldChars       = 240
	DefaultMaxFieldChars         = 2048
	DefaultSnapshotExcerptSize   = 64 * 1024
	DefaultEvidenceIndexLimit    = 2000
)

var ErrSilentDrift = errors.New("silent schema drift or soft-block detected")

// SourceRecord stores cleaned, deduplicated structured records with nullable
// is_current unique constraint so only one current row exists per (source_id, entity_key).
type SourceRecord struct {
	ID               uint64    `json:"id" gorm:"primaryKey;autoIncrement"`
	SourceID         string    `json:"source_id" gorm:"size:64;not null;uniqueIndex:idx_source_entity_current,priority:1;index:idx_source_job,priority:1"`
	EntityKey        string    `json:"entity_key" gorm:"size:191;not null;uniqueIndex:idx_source_entity_current,priority:2"`
	IsCurrent        *bool     `json:"is_current,omitempty" gorm:"uniqueIndex:idx_source_entity_current,priority:3;index"`
	ConnectorVersion int       `json:"connector_version" gorm:"not null;default:1"`
	JobID            uint64    `json:"job_id" gorm:"index:idx_source_job,priority:2;index"`
	ContentHash      string    `json:"content_hash" gorm:"size:64;not null;index"`
	PayloadJSON      string    `json:"payload_json" gorm:"type:longtext;not null"`
	SnapshotRef      string    `json:"snapshot_ref,omitempty" gorm:"size:64;index"`
	Provenance       string    `json:"provenance,omitempty" gorm:"size:24"`
	SourceURL        string    `json:"source_url,omitempty" gorm:"type:text"`
	FetchedAt        time.Time `json:"fetched_at" gorm:"index"`
	CreatedAt        time.Time `json:"created_at"`
}

func (SourceRecord) TableName() string { return "source_records" }

// SnapshotBlob stores content-addressed metadata + gzip file reference for raw source bodies.
type SnapshotBlob struct {
	SnapshotRef  string    `json:"snapshot_ref" gorm:"primaryKey;size:64;index:idx_snapshot_source_cover,priority:4"`
	SourceID     string    `json:"source_id" gorm:"size:64;index;index:idx_snapshot_source_fetched,priority:1;index:idx_snapshot_source_cover,priority:1"`
	JobID        uint64    `json:"job_id" gorm:"index;index:idx_snapshot_source_cover,priority:3"`
	SourceURL    string    `json:"source_url" gorm:"type:text"`
	Title        string    `json:"title,omitempty" gorm:"size:256"`
	ContentType  string    `json:"content_type,omitempty" gorm:"size:128"`
	GzipPath     string    `json:"gzip_path,omitempty" gorm:"size:255"`
	PlainExcerpt string    `json:"-" gorm:"type:mediumtext"`
	ByteSize     int64     `json:"byte_size"`
	FetchedAt    time.Time `json:"fetched_at" gorm:"index;index:idx_snapshot_source_fetched,priority:2;index:idx_snapshot_source_cover,priority:2"`
	CreatedAt    time.Time `json:"created_at"`
}

func (SnapshotBlob) TableName() string { return "snapshot_blobs" }

// JobRecordHit binds a CrawlTask execution to the exact SourceRecord version
// and snapshot reference observed during that run, isolating parameterized
// queries and preserving historical job exports after later record updates.
type JobRecordHit struct {
	ID          uint64    `json:"id" gorm:"primaryKey;autoIncrement"`
	JobID       uint64    `json:"job_id" gorm:"not null;uniqueIndex:idx_job_record_hit,priority:1;index:idx_job_hit_seq,priority:1"`
	RecordID    uint64    `json:"record_id" gorm:"not null;uniqueIndex:idx_job_record_hit,priority:2;index"`
	Seq         int       `json:"seq" gorm:"not null;default:0;index:idx_job_hit_seq,priority:2"`
	SnapshotRef string    `json:"snapshot_ref,omitempty" gorm:"size:64;index"`
	Provenance  string    `json:"provenance,omitempty" gorm:"size:24"`
	CreatedAt   time.Time `json:"created_at"`
}

func (JobRecordHit) TableName() string { return "job_record_hits" }

type DriftDiagnosis struct {
	Code       string         `json:"code"`
	Reason     string         `json:"reason"`
	FailedRows int            `json:"failed_rows"`
	TotalRows  int            `json:"total_rows"`
	SampleRow  map[string]any `json:"sample_row,omitempty"`
	HTTPStatus int            `json:"http_status,omitempty"`
}

type IngestInput struct {
	SourceID         string
	ConnectorVersion int
	JobID            uint64
	OutputSchema     contract.OutputSchema
	Records          []map[string]any
	Evidence         []acquisition.Response
	AllowEmptyBatch  bool
	RequireNonEmpty  bool
	SkipMinRows      bool
	StageOnly        bool
	SnapshotDir      string
	TargetURL        string
	AuthProfileID    string
	UseCaptureEvents bool
	StagedCaptures   []StagedCapture
}

type IngestResult struct {
	InputRows          int             `json:"input_rows"`
	SavedRows          int             `json:"saved_rows"`
	MatchedRows        int             `json:"matched_rows"`
	SkippedDuplicates  int             `json:"skipped_duplicates"`
	DroppedInvalidRows int             `json:"dropped_invalid_rows,omitempty"`
	SnapshotRefs       []string        `json:"snapshot_refs,omitempty"`
	RedundantBlobKeys  []string        `json:"-"`
	Drift              *DriftDiagnosis `json:"drift,omitempty"`
}

type QueryView struct {
	Matched           int               `json:"matched"`
	Returned          int               `json:"returned,omitempty"`
	Groups            map[string]int    `json:"groups,omitempty"`
	ExtractedURLs     []string          `json:"extracted_urls,omitempty"`
	URLLabels         map[string]string `json:"url_labels,omitempty"`
	TruncatedToBudget bool              `json:"truncated_to_budget,omitempty"`
	NextCursor        string            `json:"next_cursor,omitempty"`
	Records           []map[string]any  `json:"records,omitempty"`
}

type DeliveredPage struct {
	SourceID          string                `json:"source_id,omitempty"`
	JobID             uint64                `json:"job_id,omitempty"`
	Mode              string                `json:"mode,omitempty"` // receipt | query | multi_query | page
	Returned          int                   `json:"returned,omitempty"`
	Total             int64                 `json:"total"`
	Matched           int                   `json:"matched,omitempty"`
	Fields            []string              `json:"fields,omitempty"`
	Groups            map[string]int        `json:"groups,omitempty"`
	ExtractedURLs     []string              `json:"extracted_urls,omitempty"`
	URLLabels         map[string]string     `json:"url_labels,omitempty"`
	Views             map[string]*QueryView `json:"views,omitempty"`
	TruncatedToBudget bool                  `json:"truncated_to_budget,omitempty"`
	NextCursor        string                `json:"next_cursor,omitempty"`
	Summary           string                `json:"summary,omitempty"`
	Records           []map[string]any      `json:"records,omitempty"`
	SnapshotRefs      []string              `json:"snapshot_refs,omitempty"`
	SnapshotURLs      []string              `json:"snapshot_urls,omitempty"`
	ExportURLs        map[string]string     `json:"export_urls,omitempty"`
}

type EvidenceHit struct {
	SnapshotRef string    `json:"snapshot_ref"`
	SourceID    string    `json:"source_id"`
	SourceURL   string    `json:"source_url"`
	Title       string    `json:"title,omitempty"`
	Snippet     string    `json:"snippet"`
	SnapshotURL string    `json:"snapshot_url"`
	FetchedAt   time.Time `json:"fetched_at"`
	Score       float64   `json:"score,omitempty"`
}

type EvidencePage struct {
	Entries    []EvidenceHit `json:"entries"`
	Total      int           `json:"total"`
	NextCursor string        `json:"next_cursor,omitempty"`
}
