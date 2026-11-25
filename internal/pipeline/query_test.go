package pipeline

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/testdb"
)

func TestCaptureIndexTakeoverFencesPreviousWorkerDB(t *testing.T) {
	ctx := t.Context()
	db := testdb.Open(t)
	dir := t.TempDir()
	workerA, workerB := NewStore(db, dir), NewStore(db, dir)
	// Recreate the previous composite-key table to exercise its in-place upgrade.
	if err := db.Exec(`CREATE TABLE content_blobs (
		auth_profile_id VARCHAR(64) NOT NULL, content_sha256 VARCHAR(64) NOT NULL,
		object_key LONGTEXT NOT NULL, byte_size BIGINT NOT NULL,
		PRIMARY KEY (auth_profile_id, content_sha256)
	)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&CaptureEvent{}); err != nil {
		t.Fatal(err)
	}
	const raw = `<html><nav>menu only</nav><main><h1>交接证据</h1><p>Worker B publishes the result.</p></main></html>`
	event, legacy := prepareCapture("https://example.com/report", "", HTTPCaptureMode, acquisition.Response{
		Body: raw, Receipt: acquisition.Receipt{Headers: map[string]string{"content-type": "text/html"}},
	})
	if err := workerA.captureBlobStore().Put(ctx, legacy.ObjectKey, raw); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO content_blobs(auth_profile_id, content_sha256, object_key, byte_size) VALUES (?, ?, ?, ?)",
		legacy.AuthProfileID, legacy.ContentSHA256, legacy.ObjectKey, legacy.ByteSize).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&event).Error; err != nil {
		t.Fatal(err)
	}
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}

	first, err := workerA.claimCaptureIndex(ctx, 1)
	if err != nil || len(first) != 1 || first[0].ID == 0 || first[0].IndexToken == "" || first[0].ContentType != "text/html" {
		t.Fatalf("worker A claim did not preserve the blob: %+v err=%v", first, err)
	}
	claim := first[0]
	var current captureBlob
	if err := db.First(&current, claim.ID).Error; err != nil || current.IndexLeaseUntil == nil || time.Until(*current.IndexLeaseUntil) < 55*time.Second {
		t.Fatalf("missing 60-second lease: %+v err=%v", current, err)
	}
	if err := db.Model(&claim).UpdateColumn("index_lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	if indexed, err := workerB.IndexPendingCaptures(ctx, 1); err != nil || indexed != 1 {
		t.Fatalf("worker B did not take over and index: count=%d err=%v", indexed, err)
	}
	if err := workerA.completeCaptureIndex(ctx, claim, makeSnapshotChunks(claim.ID, "stale")); !errors.Is(err, errCaptureIndexClaimLost) {
		t.Fatalf("stale completion was not fenced: %v", err)
	}
	if err := workerA.failCaptureIndex(ctx, claim); !errors.Is(err, errCaptureIndexClaimLost) {
		t.Fatalf("stale failure was not fenced: %v", err)
	}
	if err := db.First(&current, claim.ID).Error; err != nil || current.IndexState != captureIndexDone || current.IndexAttempts != 2 || current.IndexedAt == nil {
		t.Fatalf("unexpected final index state: %+v err=%v", current, err)
	}
	var chunks []snapshotChunk
	if err := db.Where("blob_id = ?", claim.ID).Find(&chunks).Error; err != nil || len(chunks) != 1 ||
		chunks[0].ExtractorVersion != captureExtractorVersion || chunks[0].Body != "# 交接证据\n\nWorker B publishes the result." {
		t.Fatalf("unexpected chunks after takeover: %+v err=%v", chunks, err)
	}
	if body, err := workerA.ReadCaptureBody(ctx, event); err != nil || body != raw {
		t.Fatalf("indexing changed the archived body: err=%v", err)
	}
	found, err := workerA.SearchCaptures(ctx, "", "交接证据", nil, 5)
	if err != nil || len(found) != 1 || found[0].CaptureID != event.CaptureID {
		t.Fatalf("indexed Chinese query failed: %+v err=%v", found, err)
	}
	private, err := workerA.SearchCaptures(ctx, "another-profile", "交接证据", nil, 5)
	if err != nil || len(private) != 0 {
		t.Fatalf("indexed query crossed auth profile: %+v err=%v", private, err)
	}
}

func TestCaptureGCReclaimsOnlyUnpinnedObjectsDB(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	store := NewStore(db, t.TempDir())
	reader := NewStore(db, store.SnapshotDir)
	if endpoint := os.Getenv("GORELAY_TEST_MINIO_ENDPOINT"); endpoint != "" {
		reader.SnapshotDir = t.TempDir()
		for _, instance := range []*Store{store, reader} {
			var err error
			instance.CaptureBlobs, err = NewMinIOBlobStore(ctx, endpoint, os.Getenv("GORELAY_TEST_MINIO_BUCKET"),
				os.Getenv("GORELAY_TEST_MINIO_ACCESS_KEY"), os.Getenv("GORELAY_TEST_MINIO_SECRET_KEY"))
			if err != nil {
				t.Fatal(err)
			}
		}
		t.Log("using two MinIO clients with independent local snapshot directories")
	}
	old := acquisition.Receipt{FetchedAt: time.Now().UTC().Add(-48 * time.Hour)}
	save := func(path, body string) CaptureEvent {
		t.Helper()
		target := "https://example.com/" + path
		resp := acquisition.Response{Body: body, Receipt: old}
		event, err := store.SaveCapture(ctx, target, "", HTTPCaptureMode, time.Hour, resp)
		if err != nil {
			t.Fatal(err)
		}
		if store.CaptureBlobs != nil {
			var savedBlob captureBlob
			if err := db.Where("auth_profile_id = ? AND content_sha256 = ?", "", event.ContentSHA256).Take(&savedBlob).Error; err == nil && savedBlob.ObjectKey != "" {
				objKey := savedBlob.ObjectKey
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
					defer stop()
					if err := store.CaptureBlobs.Remove(cleanup, objKey); err != nil {
						t.Errorf("remove test object: %v", err)
					}
				})
			}
		}
		observed, err := reader.Capture(ctx, "", event.CaptureID)
		if err != nil {
			t.Fatalf("capture unavailable on reader immediately after write: %v", err)
		}
		if value, err := reader.ReadCaptureBody(ctx, observed); err != nil || value != body {
			t.Fatalf("archived bytes unavailable on reader immediately after write: %v", err)
		}
		return event
	}
	unpinnedBody, pinnedBody := "collect me "+rand.Text(), "keep me "+rand.Text()
	unpinned, pinned := save("unpinned", unpinnedBody), save("pinned", pinnedBody)
	if err := db.Create(&JobRecordHit{JobID: 1, RecordID: 1, SnapshotRef: pinned.CaptureID}).Error; err != nil {
		t.Fatal(err)
	}
	if err := store.CollectCaptures(ctx, 24*time.Hour, 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	var blob captureBlob
	if err := db.Where("content_sha256 = ?", unpinned.ContentSHA256).Take(&blob).Error; err != nil || blob.UnreferencedAt == nil {
		t.Fatalf("missing grace-period mark: %+v err=%v", blob, err)
	}
	if value, err := reader.readCaptureBlob(ctx, blob); err != nil || value != unpinnedBody {
		t.Fatalf("object lost during grace period: %v", err)
	}
	if err := db.Model(&blob).Update("unreferenced_at", old.FetchedAt).Error; err != nil {
		t.Fatal(err)
	}
	if err := store.CollectCaptures(ctx, 24*time.Hour, 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.readCaptureBlob(ctx, blob); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unreferenced object still exists: %v", err)
	}
	if _, err := reader.Capture(ctx, "", pinned.CaptureID); err != nil {
		t.Fatal(err)
	}
	if body, err := reader.ReadCaptureBody(ctx, pinned); err != nil || body != pinnedBody {
		t.Fatalf("job-pinned evidence lost: body=%q err=%v", body, err)
	}
}

func TestRecordQueryFilterSortGroupExtractURLsAndExport(t *testing.T) {
	rows := []SourceRecord{
		{ID: 1, SourceID: "books", SnapshotRef: "ref1", PayloadJSON: `{"title":"Alpha","price_gbp":20.5,"rating":"Five","body":"See https://etcd.io/docs/v3.5/ and backup"}`},
		{ID: 2, SourceID: "books", SnapshotRef: "ref1", PayloadJSON: `{"title":"Beta","price_gbp":"£57.25","rating":"Three","body":"Guide: [upgrade](https://etcd.io/docs/v3.7/upgrades/upgrade_3_7/)"}`},
		{ID: 3, SourceID: "books", SnapshotRef: "ref2", PayloadJSON: `{"title":"Gamma","price_gbp":54.23,"rating":"Five","body":"Notes https://github.com/etcd-io/etcd/blob/main/CHANGELOG/CHANGELOG-3.7.md)."}`},
		{ID: 4, SourceID: "books", SnapshotRef: "ref2", PayloadJSON: `{"title":"Delta","price_gbp":54.64,"rating":"Three","body":"No links"}`},
		{ID: 5, SourceID: "books", SnapshotRef: "ref2", PayloadJSON: `{"title":"Epsilon","price_gbp":48.0,"rating":"Five","body":"` + strings.Repeat("x", 600) + `"}`},
	}

	// 1) Filter price_gbp > 50, sort DESC, limit 2, exclude body.
	q1, err := ParseRecordQuery(map[string]any{
		"where":          []map[string]any{{"field": "price_gbp", "op": "gt", "value": 50}},
		"order_by":       "price_gbp desc",
		"limit":          2,
		"exclude_fields": []string{"body"},
	})
	if err != nil {
		t.Fatal(err)
	}
	page1, err := ApplyRecordQuery(rows, 5, "books", 0, "", DefaultMCPQueryMaxBytes, DefaultMCPPageSize, "http://127.0.0.1:8080", q1)
	if err != nil {
		t.Fatal(err)
	}
	if page1.Mode != "query" || page1.Total != 5 || page1.Matched != 3 || page1.Returned != 2 {
		t.Fatalf("unexpected counts: %+v", page1)
	}
	if page1.Records[0]["title"] != "Beta" || page1.Records[1]["title"] != "Delta" {
		t.Fatalf("unexpected sort order (currency £57.25 must sort as 57.25): %+v", page1.Records)
	}
	if _, hasBody := page1.Records[0]["body"]; hasBody {
		t.Fatalf("expected body excluded: %+v", page1.Records[0])
	}

	// 2) Filter rating == Five + group_by rating + default truncation + extract_urls.
	q2, err := ParseRecordQuery(map[string]any{
		"where":        []map[string]any{{"field": "rating", "op": "eq", "value": "Five"}},
		"order_by":     "-price_gbp",
		"fields":       []string{"title", "price_gbp", "body"},
		"group_by":     "rating",
		"limit":        1,
		"extract_urls": map[string]any{"field": "body", "pattern": "CHANGELOG"},
	})
	if err != nil {
		t.Fatal(err)
	}
	page2, err := ApplyRecordQuery(rows, 5, "books", 0, "", DefaultMCPQueryMaxBytes, DefaultMCPPageSize, "", q2)
	if err != nil {
		t.Fatal(err)
	}
	if page2.Matched != 3 || page2.Groups["Five"] != 3 || page2.Returned != 1 {
		t.Fatalf("unexpected group/match result: %+v", page2)
	}
	if page2.Records[0]["title"] != "Gamma" {
		t.Fatalf("expected Gamma as top Five-star, got %+v", page2.Records[0])
	}
	wantURL := "https://github.com/etcd-io/etcd/blob/main/CHANGELOG/CHANGELOG-3.7.md"
	if len(page2.ExtractedURLs) != 1 || page2.ExtractedURLs[0] != wantURL {
		t.Fatalf("expected clean extracted URL %q, got %v", wantURL, page2.ExtractedURLs)
	}

	// 3) GroupPrefix + ExtractURLs MUST scan all matched rows even when Limit=1 returns only the first row.
	q3, err := ParseRecordQuery(map[string]any{
		"order_by":     "price_gbp asc",
		"limit":        1,
		"group_by":     "rating",
		"group_prefix": 2,
		"fields":       []string{"title"},
		"extract_urls": map[string]any{"field": "body", "pattern": "upgrade_3_7"},
	})
	if err != nil {
		t.Fatal(err)
	}
	page3, err := ApplyRecordQuery(rows, 5, "books", 0, "", DefaultMCPQueryMaxBytes, DefaultMCPPageSize, "", q3)
	if err != nil {
		t.Fatal(err)
	}
	if page3.Returned != 1 || page3.Records[0]["title"] != "Alpha" {
		t.Fatalf("expected limit=1 ascending row Alpha, got %+v", page3.Records)
	}
	if page3.Groups["Fi"] != 3 || page3.Groups["Th"] != 2 {
		t.Fatalf("unexpected prefix groups: %+v", page3.Groups)
	}
	if len(page3.ExtractedURLs) != 1 || page3.ExtractedURLs[0] != "https://etcd.io/docs/v3.7/upgrades/upgrade_3_7/" {
		t.Fatalf("expected upgrade URL extracted across matched rows despite limit=1, got %v", page3.ExtractedURLs)
	}
}

func TestWriteSnapshotGzipConcurrentSameHashNoRace(t *testing.T) {
	dir := t.TempDir()
	gzPath := filepath.Join(dir, "ab", "abcdef1234567890.gz")
	body := strings.Repeat("identical content snapshot ", 200)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := writeSnapshotGzip(gzPath, body); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent writeSnapshotGzip failed: %v", err)
	}
	got, err := readSnapshotText(SnapshotBlob{GzipPath: filepath.ToSlash(gzPath)})
	if err != nil || !strings.Contains(got, "identical content snapshot") {
		t.Fatalf("corrupted concurrent gzip snapshot: err=%v len=%d", err, len(got))
	}
}

func TestReceiptModeAsyncArchiveAndExportDB(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	snapDir := t.TempDir()
	store := NewStore(db, snapDir)

	_, schema, err := contract.NormalizeOutputSchema([]byte(`{
		"entity_keys": ["id"],
		"fields": [
			{"name":"id","type":"string","required":true},
			{"name":"body","type":"source_text"}
		]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	longBody := strings.Repeat("markdown notes ", 40)
	recs := []map[string]any{
		{"id": "v1", "body": longBody},
		{"id": "v2", "body": longBody},
		{"id": "v3", "body": longBody},
		{"id": "v4", "body": longBody},
		{"id": "v5", "body": longBody},
	}
	ev := []acquisition.Response{{
		Body:    `<html><title>Releases</title><body>Release v5 body notes</body></html>`,
		Receipt: acquisition.Receipt{URL: "https://example.org/rel", Status: 200, FetchedAt: time.Now().UTC()},
	}}
	res, err := store.IngestBatchTx(context.Background(), db, IngestInput{
		SourceID: "rel_test", ConnectorVersion: 1, JobID: 7, OutputSchema: schema, Records: recs, Evidence: ev,
	})
	if err != nil || res.SavedRows != 5 || len(res.SnapshotRefs) != 1 {
		t.Fatalf("IngestBatchTx failed: res=%+v err=%v", res, err)
	}

	// Receipt MUST be compact (< 2 samples, truncated longBody, zero bulk dump).
	receipt, err := store.DeliverReceipt(context.Background(), "rel_test", 0, "http://127.0.0.1:8080")
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Mode != "receipt" || receipt.Total != 5 || receipt.Returned != 2 || receipt.NextCursor != "" {
		t.Fatalf("unexpected receipt envelope: %+v", receipt)
	}
	if len(receipt.ExportURLs) != 3 || receipt.ExportURLs["csv"] == "" {
		t.Fatalf("missing export URLs on receipt: %+v", receipt.ExportURLs)
	}
	if bodySample, _ := receipt.Records[0]["body"].(string); len(bodySample) > 180 {
		t.Fatalf("receipt leaked untruncated body (%d chars)", len(bodySample))
	}

	// Flush background gzip writer and verify .gz archived cleanly + SearchEvidence works.
	store.WaitSnapshots()
	ref := res.SnapshotRefs[0]
	if _, err := os.Stat(filepath.Join(snapDir, ref[:2], ref+".gz")); err != nil {
		t.Fatalf("async snapshot gzip missing after WaitSnapshots: %v", err)
	}
	evPage, err := store.SearchEvidence(context.Background(), []string{"rel_test"}, "Release v5", "", "", 5, "http://127.0.0.1:8080")
	if err != nil || evPage.Total != 1 {
		t.Fatalf("SearchEvidence failed: %+v err=%v", evPage, err)
	}

	// Verify CSV, Markdown, and JSON direct exports contain all 5 rows without hitting LLM.
	ct, csvBody, err := store.ExportRecords(context.Background(), "rel_test", 0, "csv")
	if err != nil || !strings.Contains(ct, "text/csv") || !strings.Contains(csvBody, "v5") {
		t.Fatalf("CSV export failed: ct=%q err=%v body=%q", ct, err, csvBody)
	}
	_, mdBody, err := store.ExportRecords(context.Background(), "rel_test", 0, "md")
	if err != nil || !strings.Contains(mdBody, "| v5 |") {
		t.Fatalf("Markdown export failed: err=%v body=%q", err, mdBody)
	}
}

func TestApplyRecordQueriesMultiView(t *testing.T) {
	rows := []SourceRecord{
		{ID: 1, SnapshotRef: "snap1", PayloadJSON: `{"tag":"v3.7.4","published_at":"2026-11-19T00:00:00Z","body":"See [CHANGELOG](https://github.com/etcd-io/etcd/blob/main/CHANGELOG/CHANGELOG-3.7.md) and [upgrade guide](https://etcd.io/docs/v3.7/upgrades/upgrade_3_7/)"}`},
		{ID: 2, SnapshotRef: "snap1", PayloadJSON: `{"tag":"v3.6.17","published_at":"2026-10-01T00:00:00Z","body":"No links"}`},
		{ID: 3, SnapshotRef: "snap2", PayloadJSON: `{"tag":"v3.7.1","published_at":"2026-07-23T00:00:00Z","body":"Oldest release"}`},
	}
	page, err := ApplyRecordQueries(rows, 3, "etcd", 1, DefaultMCPSafetyMaxBytes, DefaultMCPPageSize, "http://127.0.0.1:8080", map[string]*RecordQuery{
		"timeline":  {Fields: []string{"tag", "published_at"}, OrderBy: "published_at", Limit: 10},
		"series":    {GroupBy: "tag", GroupPrefix: 4},
		"v374_urls": {Where: []FilterCondition{{Field: "tag", Op: "eq", Value: "v3.7.4"}}, ExtractURLs: &URLExtractSpec{Field: "body"}},
	})
	if err != nil {
		t.Fatalf("ApplyRecordQueries failed: %v", err)
	}
	if page.Mode != "multi_query" || len(page.Views) != 3 {
		t.Fatalf("unexpected multi_query envelope: %+v", page)
	}
	// Pure aggregate & extract views MUST NOT dump unrequested rows.
	if sv := page.Views["series"]; sv == nil || sv.Groups["v3.7"] != 2 || len(sv.Records) != 0 {
		t.Fatalf("pure group_by view must omit records: %+v", sv)
	}
	uv := page.Views["v374_urls"]
	if uv == nil || len(uv.ExtractedURLs) != 2 || len(uv.Records) != 0 || uv.URLLabels["https://etcd.io/docs/v3.7/upgrades/upgrade_3_7/"] != "upgrade guide" {
		t.Fatalf("pure extract_urls view must omit records and capture markdown url_labels: %+v", uv)
	}
	// Deduplicated top-level snapshot_refs + compact _snapshot_idx row index (never repeated 64-char hashes).
	tl := page.Views["timeline"]
	if tl == nil || tl.Returned != 3 || tl.Records[0]["tag"] != "v3.7.1" {
		t.Fatalf("unexpected timeline view: %+v", tl)
	}
	snapIdx, ok := tl.Records[0]["_snapshot_idx"].(int)
	if !ok || snapIdx < 0 || snapIdx >= len(page.SnapshotRefs) || page.SnapshotRefs[snapIdx] != "snap2" {
		t.Fatalf("expected deduplicated snapshot_refs + _snapshot_idx pointing to snap2, got refs=%v row=%+v", page.SnapshotRefs, tl.Records[0])
	}
	if _, hasOld := tl.Records[0]["_snapshot_ref"]; hasOld {
		t.Fatalf("row must not repeat 64-char _snapshot_ref: %+v", tl.Records[0])
	}
	if len(page.ExportURLs) != 0 {
		t.Fatalf("non-truncated query should omit export_urls, got %+v", page.ExportURLs)
	}
	if _, err := ApplyRecordQueries(rows, 3, "etcd", 1, DefaultMCPSafetyMaxBytes, DefaultMCPPageSize, "", map[string]*RecordQuery{
		"a": {}, "b": {}, "c": {}, "d": {}, "e": {},
	}); err == nil {
		t.Fatal("expected error when exceeding MaxMCPMultiQueries")
	}
}

func TestSearchEvidenceVersionStampedCacheInvalidation(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	store := NewStore(db, t.TempDir())
	ctx := context.Background()

	// Seed snapshot 1 via DB directly (simulating another worker process).
	if err := db.Create(&SnapshotBlob{
		SnapshotRef:  "snap_v1_aaa",
		SourceID:     "src_bm25",
		JobID:        10,
		SourceURL:    "https://example.com/v1",
		Title:        "Release v1.0",
		PlainExcerpt: "Initial etcd v1.0 release notes",
		FetchedAt:    time.Now().Add(-time.Minute),
	}).Error; err != nil {
		t.Fatal(err)
	}

	page1, err := store.SearchEvidence(ctx, []string{"src_bm25"}, "v1.0", "", "", 5, "http://127.0.0.1:8080")
	if err != nil || page1.Total != 1 || page1.Entries[0].SnapshotRef != "snap_v1_aaa" {
		t.Fatalf("first SearchEvidence failed: %+v err=%v", page1, err)
	}
	// Verify second query hits cached LexicalIndex (same pointer).
	store.bm25Mu.RLock()
	cachedBefore := store.bm25Cache["src_bm25"]
	store.bm25Mu.RUnlock()
	if cachedBefore == nil {
		t.Fatal("expected bm25Cache entry to be populated")
	}
	page1Again, err := store.SearchEvidence(ctx, []string{"src_bm25"}, "v1.0", "", "", 5, "http://127.0.0.1:8080")
	if err != nil || page1Again.Total != 1 {
		t.Fatalf("cached SearchEvidence failed: %+v err=%v", page1Again, err)
	}
	store.bm25Mu.RLock()
	cachedAfterHit := store.bm25Cache["src_bm25"]
	store.bm25Mu.RUnlock()
	if cachedAfterHit != cachedBefore {
		t.Fatal("expected repeated SearchEvidence to reuse cached LexicalIndex pointer")
	}

	// Simulate cross-process write of a new snapshot without calling InvalidateSourceCache.
	if err := db.Create(&SnapshotBlob{
		SnapshotRef:  "snap_v2_bbb",
		SourceID:     "src_bm25",
		JobID:        11,
		SourceURL:    "https://example.com/v2",
		Title:        "Release v2.5",
		PlainExcerpt: "Critical consensus raft v2.5 upgrade notes",
		FetchedAt:    time.Now(),
	}).Error; err != nil {
		t.Fatal(err)
	}

	page2, err := store.SearchEvidence(ctx, []string{"src_bm25"}, "v2.5", "", "", 5, "http://127.0.0.1:8080")
	if err != nil || page2.Total != 1 || page2.Entries[0].SnapshotRef != "snap_v2_bbb" {
		t.Fatalf("expected stamp invalidation to index newly added snapshot, got %+v err=%v", page2, err)
	}
	store.bm25Mu.RLock()
	cachedAfterReload := store.bm25Cache["src_bm25"]
	store.bm25Mu.RUnlock()
	if cachedAfterReload == cachedBefore {
		t.Fatal("expected bm25Cache entry to be rebuilt after snapshot stamp changed")
	}
}

func TestMultiResponseProvenanceAndGzipIntegrity(t *testing.T) {
	db := testdb.Open(t)
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}
	snapDir := t.TempDir()
	store := NewStore(db, snapDir)
	ctx := context.Background()

	_, schema, err := contract.NormalizeOutputSchema([]byte(`{
		"entity_keys": ["id"],
		"fields": [
			{"name":"id","type":"string","required":true},
			{"name":"title","type":"string","required":true}
		]
	}`))
	if err != nil {
		t.Fatal(err)
	}

	ev1 := acquisition.Response{
		Body:    `<html><title>Page 1</title><body>Page 1 body content</body></html>`,
		Receipt: acquisition.Receipt{RequestedURL: "https://jobs.test/list?page=1", URL: "https://jobs.test/list?page=1", Status: 200, FetchedAt: time.Now().UTC()},
	}
	ev2 := acquisition.Response{
		Body:    `<html><title>Page 2</title><body>Page 2 body content</body></html>`,
		Receipt: acquisition.Receipt{RequestedURL: "https://jobs.test/list?page=2", URL: "https://jobs.test/list?page=2", Status: 200, FetchedAt: time.Now().UTC()},
	}
	recs := []map[string]any{
		{"id": "j1", "title": "Job 1", "source_url": "https://jobs.test/detail/1", "_evidence_url": "https://jobs.test/list?page=1"},
		{"id": "j2", "title": "Job 2", "source_url": "https://jobs.test/list?page=2"},
		{"id": "j3", "title": "Job 3 Ambiguous", "source_url": "https://jobs.test/detail/unfetched"},
	}

	res, err := store.IngestBatchTx(ctx, db, IngestInput{
		SourceID: "prov_src", ConnectorVersion: 1, JobID: 101, OutputSchema: schema, Records: recs, Evidence: []acquisition.Response{ev1, ev2},
	})
	if err != nil || res.SavedRows != 3 || res.MatchedRows != 3 || len(res.SnapshotRefs) != 2 {
		t.Fatalf("IngestBatchTx multi-page provenance failed: res=%+v err=%v", res, err)
	}

	// Verify gzip files are already synchronously persisted on disk before IngestBatchTx returns.
	ref1, ref2 := res.SnapshotRefs[0], res.SnapshotRefs[1]
	gz1Path := filepath.Join(snapDir, ref1[:2], ref1+".gz")
	if _, err := os.Stat(gz1Path); err != nil {
		t.Fatalf("expected synchronous gzip persistence before commit, got %v", err)
	}

	page, err := store.DeliverRecordsPage(ctx, "prov_src", 101, "", DefaultMCPResponseMaxBytes, 20, "http://127.0.0.1:8080")
	if err != nil || page.Returned != 3 {
		t.Fatalf("DeliverRecordsPage failed: %+v err=%v", page, err)
	}
	if page.Records[0]["_snapshot_ref"] != ref1 {
		t.Fatalf("j1 should bind ref1 via _evidence_url, got %+v", page.Records[0])
	}
	if page.Records[1]["_snapshot_ref"] != ref2 {
		t.Fatalf("j2 should bind ref2 via source_url, got %+v", page.Records[1])
	}
	if _, hasFake := page.Records[2]["_snapshot_ref"]; hasFake || page.Records[2]["_provenance"] != "unmatched" {
		t.Fatalf("unmatched multi-page row must NOT fall back to ref1 and must mark _provenance=unmatched: %+v", page.Records[2])
	}

	// Next job hits unchanged j2 with a NEW evidence response -> job 102's JobRecordHit MUST bind to ref_new, while job 101 keeps ref2.
	ev2New := acquisition.Response{
		Body:    `<html><title>Page 2 Refreshed</title><body>Page 2 refreshed wrapper</body></html>`,
		Receipt: acquisition.Receipt{URL: "https://jobs.test/list?page=2", Status: 200, FetchedAt: time.Now().UTC()},
	}
	res2, err := store.IngestBatchTx(ctx, db, IngestInput{
		SourceID: "prov_src", ConnectorVersion: 1, JobID: 102, OutputSchema: schema,
		Records:  []map[string]any{{"id": "j2", "title": "Job 2", "source_url": "https://jobs.test/list?page=2"}},
		Evidence: []acquisition.Response{ev2New},
	})
	if err != nil || res2.SavedRows != 0 || res2.MatchedRows != 1 || res2.SnapshotRefs[0] == ref2 {
		t.Fatalf("unexpected second job ingest: %+v err=%v", res2, err)
	}
	p102, err := store.DeliverRecordsPage(ctx, "prov_src", 102, "", DefaultMCPResponseMaxBytes, 20, "http://127.0.0.1:8080")
	if err != nil || p102.Returned != 1 || p102.Records[0]["_snapshot_ref"] != res2.SnapshotRefs[0] {
		t.Fatalf("expected job 102 hit to carry new snapshot_ref %s, got %+v err=%v", res2.SnapshotRefs[0], p102, err)
	}

	// Corrupt/delete gzip on disk -> SearchEvidence snapshot_ref read MUST fail instead of silently falling back to PlainExcerpt.
	if err := os.Remove(gz1Path); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SearchEvidence(ctx, nil, "", ref1, "", 5, "http://127.0.0.1:8080"); err == nil {
		t.Fatal("expected SearchEvidence to fail explicitly when archived .gz file is missing rather than falling back silently")
	}
}
