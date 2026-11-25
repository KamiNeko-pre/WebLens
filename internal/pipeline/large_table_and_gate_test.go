package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/testdb"
)

func TestLargeTableProjectJobViewAndStreamingExportBeyond5000Rows(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	store := NewStore(db, t.TempDir())
	ctx := context.Background()

	const totalRows = 5001
	const jobID = uint64(777)
	now := time.Now().UTC()
	isCur := true

	records := make([]SourceRecord, totalRows)
	for i := 0; i < totalRows; i++ {
		cat := "even"
		if i%2 == 1 {
			cat = "odd"
		}
		records[i] = SourceRecord{
			SourceID:         "large_table_src",
			EntityKey:        fmt.Sprintf("k_%05d", i),
			IsCurrent:        &isCur,
			ConnectorVersion: 1,
			JobID:            jobID,
			ContentHash:      fmt.Sprintf("h_%05d", i),
			PayloadJSON:      fmt.Sprintf(`{"idx":%d,"cat":%q}`, i, cat),
			SnapshotRef:      "cap_large_1",
			SourceURL:        "https://api.example.org/large",
			FetchedAt:        now,
		}
	}
	if err := db.CreateInBatches(&records, 500).Error; err != nil {
		t.Fatal(err)
	}
	hits := make([]JobRecordHit, totalRows)
	for i, r := range records {
		hits[i] = JobRecordHit{
			JobID:       jobID,
			RecordID:    r.ID,
			Seq:         i + 1,
			SnapshotRef: "cap_large_1",
		}
	}
	if err := db.CreateInBatches(&hits, 500).Error; err != nil {
		t.Fatal(err)
	}

	// 1. Small slice (limit=10) on 5,001-row job MUST succeed without hitting a 5,000-row cliff.
	view, err := store.ProjectJobView(ctx, "large_table_src", jobID, RecordQuery{Limit: 10}, []string{"idx", "cat"})
	if err != nil {
		t.Fatalf("ProjectJobView(limit=10) failed on 5001-row job: %v", err)
	}
	if len(view.Rows) != 10 {
		t.Fatalf("expected 10 rows, got %d", len(view.Rows))
	}

	// 2. GroupBy over all 5,001 rows streams cleanly and aggregates accurately.
	grouped, err := store.ProjectJobView(ctx, "large_table_src", jobID, RecordQuery{GroupBy: "cat", OrderBy: "count desc"}, []string{"idx", "cat"})
	if err != nil {
		t.Fatalf("ProjectJobView(group_by) failed on 5001-row job: %v", err)
	}
	if len(grouped.Rows) != 2 || grouped.Rows[0]["cat"] != "even" || grouped.Rows[0]["count"] != 2501 || grouped.Rows[1]["count"] != 2500 {
		t.Fatalf("unexpected group_by counts: %+v", grouped.Rows)
	}

	// 3. IncludeProvenance adds _capture_ref and _source_url columns to CSV when requested.
	provView, err := store.ProjectJobView(ctx, "large_table_src", jobID, RecordQuery{Limit: 3, IncludeProvenance: true}, []string{"idx", "cat"})
	if err != nil {
		t.Fatalf("ProjectJobView(include_provenance) failed: %v", err)
	}
	csvWithProv, err := provView.CSV()
	if err != nil || !strings.Contains(csvWithProv, "idx,cat,_capture_ref,_source_url") || !strings.Contains(csvWithProv, "cap_large_1,https://api.example.org/large") {
		t.Fatalf("expected provenance columns in CSV, got err=%v body=%q", err, csvWithProv)
	}

	// 4. Default ExportRecords exports ALL 5,001 rows without silent 5,000-row truncation.
	ct, body, err := store.ExportRecords(ctx, "", jobID, "json")
	if err != nil || !strings.Contains(ct, "application/json") {
		t.Fatalf("ExportRecords failed: ct=%q err=%v", ct, err)
	}
	var env struct {
		Total     int              `json:"total"`
		Truncated bool             `json:"truncated"`
		Records   []map[string]any `json:"records"`
	}
	if err := json.Unmarshal([]byte(body), &env); err != nil {
		t.Fatal(err)
	}
	if env.Total != totalRows || len(env.Records) != totalRows || env.Truncated {
		t.Fatalf("expected all %d rows exported untruncated, got total=%d len=%d truncated=%v", totalRows, env.Total, len(env.Records), env.Truncated)
	}

	// 5. Explicit limit pagination returns Truncated=true + NextAfterID and resumes cleanly.
	p1, err := store.ExportRecordsWithOptions(ctx, "", jobID, "json", ExportOptions{Limit: 100})
	if err != nil || !p1.Truncated || p1.ExportedRows != 100 || p1.TotalRows != totalRows || p1.NextAfterID == 0 {
		t.Fatalf("expected truncated page 1 metadata, got %+v err=%v", p1, err)
	}
	p2, err := store.ExportRecordsWithOptions(ctx, "", jobID, "json", ExportOptions{AfterID: p1.NextAfterID, Limit: 100})
	if err != nil || !p2.Truncated || p2.ExportedRows != 100 || p2.NextAfterID <= p1.NextAfterID {
		t.Fatalf("expected clean continuation page 2, got %+v err=%v", p2, err)
	}
}

func TestIngestBatchDropsInvalidRequiredRowsWithinTolerance(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	store := NewStore(db, t.TempDir())
	schema := contract.OutputSchema{
		Fields: []contract.OutputField{
			{Name: "id", Type: "string", Required: true},
			{Name: "title", Type: "string", Required: true},
		},
		EntityKeys: []string{"id"},
	}
	rows := make([]map[string]any, 0, 10)
	for i := 1; i <= 9; i++ {
		rows = append(rows, map[string]any{"id": fmt.Sprintf("ok_%d", i), "title": fmt.Sprintf("Job %d", i)})
	}
	// 1 broken row out of 10 (10% <= 20% drift gate threshold): must be dropped, NOT persisted!
	rows = append(rows, map[string]any{"id": "bad_10", "title": ""})

	ev := []acquisition.Response{{
		Body:    `{"ok":true}`,
		Receipt: acquisition.Receipt{URL: "https://api.example.org/jobs", Status: 200},
	}}
	res, err := store.IngestBatchTx(context.Background(), db, IngestInput{
		SourceID:         "drop_invalid_src",
		ConnectorVersion: 1,
		JobID:            55,
		OutputSchema:     schema,
		Records:          rows,
		Evidence:         ev,
	})
	if err != nil {
		t.Fatalf("expected ingest to succeed within 20%% tolerance, got err=%v", err)
	}
	if res.SavedRows != 9 || res.DroppedInvalidRows != 1 {
		t.Fatalf("expected SavedRows=9 DroppedInvalidRows=1, got %+v", res)
	}
	var count int64
	if err := db.Model(&SourceRecord{}).Where("source_id = ? AND entity_key = ?", "drop_invalid_src", "bad_10").Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("broken required-field row must not be persisted in source_records")
	}
}

func TestProjectJobViewSourceURLGroupPrefixDefaultDescAndExistsOps(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	store := NewStore(db, t.TempDir())
	ctx := context.Background()
	now := time.Now().UTC()
	isCur := true

	samples := []struct {
		key  string
		json string
		url  string
	}{
		{"a", `{"title":"Item A","published_at":"2026-11-24T01:00:00Z","hf_id":"org/a"}`, "https://api.example.org/a"},
		{"b", `{"title":"Item B","published_at":"2026-11-25T02:00:00Z","hf_id":"org/b"}`, "https://api.example.org/b"},
		{"c", `{"title":"Item C","published_at":"2026-11-25T18:00:00Z","hf_id":""}`, "https://api.example.org/c"},
	}
	for i, s := range samples {
		rec := SourceRecord{
			SourceID: "ux_query_src", EntityKey: s.key, IsCurrent: &isCur, JobID: 888,
			ContentHash: "h" + s.key, PayloadJSON: s.json, SnapshotRef: "cap_ux1", SourceURL: s.url, FetchedAt: now,
		}
		if err := db.Create(&rec).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&JobRecordHit{JobID: 888, RecordID: rec.ID, Seq: i + 1, SnapshotRef: "cap_ux1"}).Error; err != nil {
			t.Fatal(err)
		}
	}

	// 1. Projecting source_url works seamlessly from SourceRecord.SourceURL fallback.
	v, err := store.ProjectJobView(ctx, "ux_query_src", 888, RecordQuery{
		Where: []FilterCondition{{Field: "hf_id", Op: "exists"}},
	}, []string{"title", "source_url"})
	if err != nil || len(v.Rows) != 2 || v.Rows[0]["source_url"] != "https://api.example.org/a" {
		t.Fatalf("expected exists filter + source_url projection, got %+v err=%v", v.Rows, err)
	}

	// 2. is_null matches empty string / missing field.
	vNull, err := store.ProjectJobView(ctx, "ux_query_src", 888, RecordQuery{
		Where: []FilterCondition{{Field: "hf_id", Op: "is_null"}},
	}, []string{"title"})
	if err != nil || len(vNull.Rows) != 1 || vNull.Rows[0]["title"] != "Item C" {
		t.Fatalf("expected is_null to match Item C, got %+v err=%v", vNull.Rows, err)
	}

	// 3. group_by + group_prefix=10 buckets by YYYY-MM-DD and sorts count DESC by default.
	g, err := store.ProjectJobView(ctx, "ux_query_src", 888, RecordQuery{
		GroupBy:     "published_at",
		GroupPrefix: 10,
	}, []string{"title", "published_at"})
	if err != nil || len(g.Rows) != 2 {
		t.Fatalf("expected 2 date buckets, got %+v err=%v", g.Rows, err)
	}
	if g.Rows[0]["published_at"] != "2026-11-25" || g.Rows[0]["count"] != 2 {
		t.Fatalf("expected highest count bucket 2026-11-25 (2) first by default, got %+v", g.Rows)
	}
}

func TestRenderCaptureBodyIgnoresZeroRowObfuscatedEmbeddedJSON(t *testing.T) {
	html := `<html><head><script type="application/json" id="wiz-boot">{"AfY8Hf":"xyz","CmfRSc":123}</script></head><body><app-root></app-root><script type="module" src="/main.js"></script></body></html>`
	content, format := RenderCaptureBody(html, CaptureEvent{
		URL:         "https://spa.example.org/pricing",
		FinalURL:    "https://spa.example.org/pricing",
		ContentType: "text/html; charset=utf-8",
	})
	if format == "json" || strings.Contains(content, "AfY8Hf") {
		t.Fatalf("must not treat 0-row obfuscated boot JSON as rendered page body: format=%q content=%q", format, content)
	}
}
