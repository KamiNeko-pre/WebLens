package pipeline

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/knowledge"
	"gorelay/internal/repository"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var reTitleTag = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)

type pendingSnapshotWrite struct {
	gzPath string
	body   string
}

type cachedDecodedSet struct {
	sourceID      string
	versionStamp  string
	total         int64
	decoded       []decodedRecord
	notice        string
	unreconstruct bool
	loadedAt      time.Time
}

type cachedEvidenceIndex struct {
	stamp     string
	sourceIDs []string
	blobs     []SnapshotBlob
	byRef     map[string]SnapshotBlob
	index     *knowledge.LexicalIndex
}

type Store struct {
	DB               *gorm.DB
	SnapshotDir      string
	CaptureBlobs     BlobStore
	MaxQueryBytes    int
	MaxEvidenceBlobs int

	snapOnce sync.Once
	snapSem  chan struct{}
	snapWG   sync.WaitGroup

	cacheMu  sync.RWMutex
	rowCache map[string]*cachedDecodedSet
	loadMu   sync.Mutex
	loading  map[string]*sync.Mutex

	bm25Mu    sync.RWMutex
	bm25Cache map[string]*cachedEvidenceIndex
}

// InvalidateSourceCache evicts any cached pre-decoded records and BM25 indexes for sourceID.
func (s *Store) InvalidateSourceCache(sourceID string) {
	if s == nil || sourceID == "" {
		return
	}
	s.cacheMu.Lock()
	for k, entry := range s.rowCache {
		if k == sourceID || (entry != nil && entry.sourceID == sourceID) {
			delete(s.rowCache, k)
		}
	}
	s.cacheMu.Unlock()

	s.bm25Mu.Lock()
	for k, entry := range s.bm25Cache {
		for _, id := range entry.sourceIDs {
			if id == sourceID {
				delete(s.bm25Cache, k)
				break
			}
		}
	}
	s.bm25Mu.Unlock()
}

func (s *Store) QuerySafetyMaxBytes() int {
	if s != nil && s.MaxQueryBytes > 0 {
		return s.MaxQueryBytes
	}
	return DefaultMCPSafetyMaxBytes
}

func NewStore(db *gorm.DB, snapshotDir string) *Store {
	if strings.TrimSpace(snapshotDir) == "" {
		snapshotDir = filepath.Join("data", "snapshots")
	}
	maxBlobs := 0
	if raw := strings.TrimSpace(os.Getenv("GORELAY_MAX_EVIDENCE_BLOBS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > 50000 {
				n = 50000
			}
			maxBlobs = n
		}
	}
	return &Store{
		DB:               db,
		SnapshotDir:      snapshotDir,
		MaxEvidenceBlobs: maxBlobs,
		snapSem:          make(chan struct{}, 16),
	}
}

func (s *Store) initArchiver() {
	s.snapOnce.Do(func() {
		if s.snapSem == nil {
			s.snapSem = make(chan struct{}, 16)
		}
	})
}

// WaitSnapshots blocks until all background snapshot gzip writes finish.
func (s *Store) WaitSnapshots() {
	s.snapWG.Wait()
}

func (s *Store) writeSnapshotGzipsSync(items []pendingSnapshotWrite) error {
	if len(items) == 0 {
		return nil
	}
	s.initArchiver()
	errCh := make(chan error, len(items))
	var wg sync.WaitGroup
	for _, item := range items {
		it := item
		wg.Add(1)
		s.snapWG.Add(1)
		go func() {
			defer wg.Done()
			defer s.snapWG.Done()
			s.snapSem <- struct{}{}
			defer func() { <-s.snapSem }()
			if err := writeSnapshotGzip(it.gzPath, it.body); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return fmt.Errorf("persist snapshot gzip: %w", err)
		}
	}
	return nil
}

func prepareSnapshotBlob(snapshotDir, sourceID string, jobID uint64, resp acquisition.Response) (string, string, SnapshotBlob) {
	if strings.TrimSpace(snapshotDir) == "" {
		snapshotDir = filepath.Join("data", "snapshots")
	}
	sum := sha256.Sum256([]byte(resp.Body))
	ref := hex.EncodeToString(sum[:])
	gzPath := filepath.Join(snapshotDir, ref[:2], ref+".gz")
	title := extractTitle(resp.Body)
	excerpt := SanitizeText(resp.Body)
	if len(excerpt) > DefaultSnapshotExcerptSize {
		excerpt = excerpt[:DefaultSnapshotExcerptSize]
	}
	fetched := resp.Receipt.FetchedAt
	if fetched.IsZero() {
		fetched = time.Now().UTC()
	}
	blob := SnapshotBlob{
		SnapshotRef:  ref,
		SourceID:     sourceID,
		JobID:        jobID,
		SourceURL:    resp.Receipt.URL,
		Title:        title,
		ContentType:  resp.Receipt.Headers["content-type"],
		GzipPath:     filepath.ToSlash(gzPath),
		PlainExcerpt: excerpt,
		ByteSize:     int64(len(resp.Body)),
		FetchedAt:    fetched,
	}
	return ref, gzPath, blob
}

func writeSnapshotGzip(gzPath, body string) error {
	if _, err := os.Stat(gzPath); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir := filepath.Dir(gzPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create snapshot dir: %w", err)
	}
	compressed, err := gzipSnapshot(body)
	if err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, filepath.Base(gzPath)+".*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(compressed); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, gzPath); err != nil {
		_ = os.Remove(tmpPath)
		// Content-addressed file already committed by a concurrent writer.
		if _, statErr := os.Stat(gzPath); statErr == nil {
			return nil
		}
		return err
	}
	return nil
}

func gzipSnapshot(body string) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := io.WriteString(zw, body); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func Migrate(db *gorm.DB) error {
	return repository.WithMigrationLock(db, func(tx *gorm.DB) error {
		mysql := tx.Dialector != nil && tx.Dialector.Name() == "mysql"
		legacy := mysql &&
			tx.Migrator().HasTable(&captureBlob{}) && !tx.Migrator().HasColumn(&captureBlob{}, "id")
		if legacy {
			if err := tx.Exec(`ALTER TABLE content_blobs
				ADD UNIQUE KEY uk_auth_sha (auth_profile_id, content_sha256),
				DROP PRIMARY KEY, ADD COLUMN id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY FIRST`).Error; err != nil {
				return err
			}
		}
		if err := tx.AutoMigrate(&SourceRecord{}, &SnapshotBlob{}, &JobRecordHit{}, &captureBlob{}, &CaptureEvent{}, &urlSnapshotCache{}, &snapshotChunk{}); err != nil {
			return err
		}
		if mysql {
			if !tx.Migrator().HasIndex(&snapshotChunk{}, "idx_snapshot_chunks_ngram") {
				if err := tx.Exec("ALTER TABLE snapshot_chunks ADD FULLTEXT INDEX idx_snapshot_chunks_ngram (body) WITH PARSER ngram").Error; err != nil {
					return err
				}
			}
			return tx.Exec(`UPDATE content_blobs AS b
				SET b.content_type = COALESCE((SELECT c.content_type FROM capture_events AS c
					WHERE c.auth_profile_id = b.auth_profile_id AND c.content_sha256 = b.content_sha256
					ORDER BY c.fetched_at ASC, c.capture_id ASC LIMIT 1), '')
				WHERE b.content_type IS NULL`).Error
		}
		return nil
	})
}

// ArchiveSnapshot compresses raw HTTP bytes synchronously with gzip under content-addressed
// storage and optionally stores bounded metadata + excerpt in snapshot_blobs.
func ArchiveSnapshot(ctx context.Context, tx *gorm.DB, snapshotDir, sourceID string, jobID uint64, resp acquisition.Response) (string, error) {
	if resp.Body == "" {
		return "", nil
	}
	ref, gzPath, blob := prepareSnapshotBlob(snapshotDir, sourceID, jobID, resp)
	if err := writeSnapshotGzip(gzPath, resp.Body); err != nil {
		return "", err
	}
	if tx == nil {
		return ref, nil
	}
	if err := tx.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&blob).Error; err != nil {
		return "", err
	}
	return ref, nil
}

// IngestBatchTx validates, sanitizes, deduplicates, and version-updates records atomically,
// while offloading raw HTTP gzip disk compression asynchronously out of the critical path.
func (s *Store) IngestBatchTx(ctx context.Context, tx *gorm.DB, in IngestInput) (IngestResult, error) {
	out := IngestResult{InputRows: len(in.Records)}
	checkSchema := in.OutputSchema
	if in.SkipMinRows {
		checkSchema.MinRows = 0
	}
	if drift := CheckSilentDrift(in.Records, checkSchema, in.Evidence, in.AllowEmptyBatch && !in.RequireNonEmpty); drift != nil {
		out.Drift = drift
		return out, fmt.Errorf("%w: %s", ErrSilentDrift, drift.Reason)
	}
	if tx == nil {
		tx = s.DB
	}

	dir := in.SnapshotDir
	if dir == "" {
		dir = s.SnapshotDir
	}

	urlToRef := make(map[string]string, len(in.Evidence)*4)
	refToURL := make(map[string]string, len(in.Evidence))
	pendingGzips := make([]pendingSnapshotWrite, 0, len(in.Evidence))
	var singleEvidenceRef string
	var singleEvidenceURL string
	evidenceCount := 0
	stagedIdx := 0
	for _, ev := range in.Evidence {
		if ev.Body == "" {
			continue
		}
		evidenceCount++
		var ref string
		if in.UseCaptureEvents {
			if stagedIdx < len(in.StagedCaptures) {
				staged := in.StagedCaptures[stagedIdx]
				stagedIdx++
				staged.Event.SourceID, staged.Event.JobID = in.SourceID, in.JobID
				redundantKey, attachErr := s.attachStagedCaptureTx(ctx, tx.WithContext(ctx), &staged.Event, &staged.Blob, staged.UploadedKey)
				if errors.Is(attachErr, errCaptureBlobNeedsUpload) {
					if err := s.insertCaptureFallback(ctx, tx.WithContext(ctx), &staged.Event, &staged.Blob, staged.Body); err != nil {
						return out, err
					}
				} else if attachErr != nil {
					return out, attachErr
				} else if redundantKey != "" {
					out.RedundantBlobKeys = append(out.RedundantBlobKeys, redundantKey)
				}
				ref = staged.Event.CaptureID
			} else {
				target := ev.Receipt.RequestedURL
				if target == "" {
					target = ev.Receipt.URL
				}
				if target == "" {
					target = in.TargetURL
				}
				mode := uint8(HTTPCaptureMode)
				if ev.Receipt.Method == "RENDER" {
					mode = BrowserCaptureMode
				}
				event, blob := prepareCapture(target, in.AuthProfileID, mode, ev)
				event.SourceID, event.JobID = in.SourceID, in.JobID
				if err := s.insertCaptureFallback(ctx, tx.WithContext(ctx), &event, &blob, ev.ArchiveBody()); err != nil {
					return out, err
				}
				ref = event.CaptureID
			}
		} else {
			var gzPath string
			var blob SnapshotBlob
			ref, gzPath, blob = prepareSnapshotBlob(dir, in.SourceID, in.JobID, ev)
			if err := tx.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&blob).Error; err != nil {
				return out, err
			}
			pendingGzips = append(pendingGzips, pendingSnapshotWrite{gzPath: gzPath, body: ev.Body})
		}
		evURL := strings.TrimSpace(ev.Receipt.URL)
		if evURL == "" {
			evURL = strings.TrimSpace(ev.Receipt.RequestedURL)
		}
		if evURL != "" && ref != "" {
			refToURL[ref] = evURL
		}
		if evidenceCount == 1 {
			singleEvidenceRef = ref
			singleEvidenceURL = evURL
		} else {
			singleEvidenceRef = ""
			singleEvidenceURL = ""
		}
		registerEvidenceURLs(urlToRef, ref, ev)
		out.SnapshotRefs = append(out.SnapshotRefs, ref)
	}
	if err := s.writeSnapshotGzipsSync(pendingGzips); err != nil {
		return out, err
	}

	var nextSeq int
	if in.JobID > 0 && len(in.Records) > 0 {
		if err := tx.WithContext(ctx).Model(&JobRecordHit{}).
			Select("COALESCE(MAX(seq), 0)").
			Where("job_id = ?", in.JobID).
			Scan(&nextSeq).Error; err != nil {
			return out, err
		}
	}

	now := time.Now().UTC()
	currentTrue := true
	seenKeys := make(map[string]string, len(in.Records))
	pendingHits := make([]JobRecordHit, 0, len(in.Records))
	hitIdxByRecord := make(map[uint64]int, len(in.Records))
	appendHit := func(recordID uint64, ref, provenance string) {
		if in.JobID == 0 || recordID == 0 {
			return
		}
		if idx, exists := hitIdxByRecord[recordID]; exists {
			if ref != "" {
				pendingHits[idx].SnapshotRef = ref
				pendingHits[idx].Provenance = provenance
			}
			return
		}
		nextSeq++
		hitIdxByRecord[recordID] = len(pendingHits)
		pendingHits = append(pendingHits, JobRecordHit{
			JobID:       in.JobID,
			RecordID:    recordID,
			Seq:         nextSeq,
			SnapshotRef: ref,
			Provenance:  provenance,
		})
	}

	for _, rawRow := range in.Records {
		if !RowSatisfiesSchema(rawRow, in.OutputSchema) {
			out.DroppedInvalidRows++
			continue
		}
		proj := SanitizeAndProject(rawRow, in.OutputSchema)
		if prevHash, dup := seenKeys[proj.EntityKey]; dup && prevHash == proj.ContentHash {
			out.SkippedDuplicates++
			continue
		}
		seenKeys[proj.EntityKey] = proj.ContentHash

		ref, provenance := resolveRowProvenance(evidenceCount, singleEvidenceRef, urlToRef, proj)

		var existing SourceRecord
		findErr := tx.WithContext(ctx).
			Where("source_id = ? AND entity_key = ? AND is_current = ?", in.SourceID, proj.EntityKey, true).
			First(&existing).Error
		if findErr == nil {
			if existing.ContentHash == proj.ContentHash {
				out.SkippedDuplicates++
				appendHit(existing.ID, ref, provenance)
				continue
			}
			if !in.StageOnly {
				if err := tx.WithContext(ctx).Model(&SourceRecord{}).Where("id = ?", existing.ID).Update("is_current", nil).Error; err != nil {
					return out, err
				}
			}
		} else if !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return out, findErr
		}

		if in.StageOnly && in.JobID > 0 {
			var staged SourceRecord
			stageErr := tx.WithContext(ctx).
				Where("source_id = ? AND entity_key = ? AND job_id = ? AND is_current IS NULL", in.SourceID, proj.EntityKey, in.JobID).
				Order("id DESC").
				First(&staged).Error
			if stageErr == nil && staged.ContentHash == proj.ContentHash {
				out.SkippedDuplicates++
				appendHit(staged.ID, ref, provenance)
				continue
			} else if stageErr != nil && !errors.Is(stageErr, gorm.ErrRecordNotFound) {
				return out, stageErr
			}
		}

		var isCurrent *bool
		if !in.StageOnly {
			isCurrent = &currentTrue
		}
		rowSourceURL := strings.TrimSpace(proj.SourceURL)
		if rowSourceURL == "" && ref != "" {
			rowSourceURL = refToURL[ref]
		}
		if rowSourceURL == "" {
			rowSourceURL = singleEvidenceURL
		}
		rec := SourceRecord{
			SourceID:         in.SourceID,
			EntityKey:        proj.EntityKey,
			IsCurrent:        isCurrent,
			ConnectorVersion: in.ConnectorVersion,
			JobID:            in.JobID,
			ContentHash:      proj.ContentHash,
			PayloadJSON:      proj.PayloadJSON,
			SnapshotRef:      ref,
			Provenance:       provenance,
			SourceURL:        rowSourceURL,
			FetchedAt:        now,
		}
		if err := tx.WithContext(ctx).Create(&rec).Error; err != nil {
			return out, err
		}
		appendHit(rec.ID, ref, provenance)
		out.SavedRows++
	}
	if len(pendingHits) > 0 {
		if err := tx.WithContext(ctx).
			Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "job_id"}, {Name: "record_id"}},
				DoUpdates: clause.AssignmentColumns([]string{"snapshot_ref", "provenance"}),
			}).
			CreateInBatches(&pendingHits, 200).Error; err != nil {
			return out, err
		}
		out.MatchedRows = len(pendingHits)
	}
	if !in.StageOnly {
		s.InvalidateSourceCache(in.SourceID)
	}
	return out, nil
}

// PromoteJobToCurrentTx atomically publishes all staged rows recorded by jobID
// to is_current = true inside the caller's finalization transaction so failed
// or incomplete multi-page refreshes never mutate the published source table.
func (s *Store) PromoteJobToCurrentTx(ctx context.Context, tx *gorm.DB, sourceID string, jobID uint64) error {
	if jobID == 0 || strings.TrimSpace(sourceID) == "" {
		return nil
	}
	if tx == nil {
		tx = s.DB
	}
	type stagedRow struct {
		RecordID  uint64 `gorm:"column:record_id"`
		EntityKey string `gorm:"column:entity_key"`
		IsCurrent *bool  `gorm:"column:is_current"`
	}
	var hits []stagedRow
	if err := tx.WithContext(ctx).
		Table("job_record_hits").
		Select("job_record_hits.record_id, source_records.entity_key, source_records.is_current").
		Joins("INNER JOIN source_records ON source_records.id = job_record_hits.record_id").
		Where("job_record_hits.job_id = ? AND source_records.source_id = ?", jobID, sourceID).
		Order("job_record_hits.seq ASC, job_record_hits.id ASC").
		Scan(&hits).Error; err != nil {
		return err
	}
	if len(hits) == 0 {
		return nil
	}

	type winner struct {
		recordID  uint64
		isCurrent bool
	}
	latestByKey := make(map[string]winner, len(hits))
	keyOrder := make([]string, 0, len(hits))
	for _, h := range hits {
		if _, seen := latestByKey[h.EntityKey]; !seen {
			keyOrder = append(keyOrder, h.EntityKey)
		}
		latestByKey[h.EntityKey] = winner{
			recordID:  h.RecordID,
			isCurrent: h.IsCurrent != nil && *h.IsCurrent,
		}
	}

	keysToSwap := make([]string, 0, len(keyOrder))
	idsToPromote := make([]uint64, 0, len(keyOrder))
	for _, k := range keyOrder {
		w := latestByKey[k]
		if w.isCurrent {
			continue
		}
		keysToSwap = append(keysToSwap, k)
		idsToPromote = append(idsToPromote, w.recordID)
	}
	if len(idsToPromote) == 0 {
		return nil
	}

	const batchSize = 200
	for start := 0; start < len(keysToSwap); start += batchSize {
		end := min(len(keysToSwap), start+batchSize)
		if err := tx.WithContext(ctx).Model(&SourceRecord{}).
			Where("source_id = ? AND is_current = ? AND entity_key IN ?", sourceID, true, keysToSwap[start:end]).
			Update("is_current", nil).Error; err != nil {
			return err
		}
	}
	for start := 0; start < len(idsToPromote); start += batchSize {
		end := min(len(idsToPromote), start+batchSize)
		if err := tx.WithContext(ctx).Model(&SourceRecord{}).
			Where("id IN ?", idsToPromote[start:end]).
			Update("is_current", true).Error; err != nil {
			return err
		}
	}
	s.InvalidateSourceCache(sourceID)
	return nil
}

func registerEvidenceURLs(urlToRef map[string]string, ref string, ev acquisition.Response) {
	for _, raw := range []string{ev.Receipt.URL, ev.Receipt.RequestedURL} {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		urlToRef[raw] = ref
		if trimmed := strings.TrimRight(raw, "/"); trimmed != "" {
			urlToRef[trimmed] = ref
		}
	}
}

func resolveRowProvenance(evidenceCount int, singleEvidenceRef string, urlToRef map[string]string, proj ProjectedRow) (string, string) {
	for _, candidate := range []string{proj.EvidenceURL, proj.SourceURL} {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		if matched, ok := urlToRef[candidate]; ok {
			return matched, "matched"
		}
		if trimmed := strings.TrimRight(candidate, "/"); trimmed != "" {
			if matched, ok := urlToRef[trimmed]; ok {
				return matched, "matched"
			}
		}
	}
	if evidenceCount == 1 && singleEvidenceRef != "" {
		return singleEvidenceRef, "single_batch"
	}
	if evidenceCount > 1 {
		return "", "unmatched"
	}
	return "", ""
}

type jobQueryResolution struct {
	Query         *gorm.DB
	SelectCols    string
	Notice        string
	Unreconstruct bool
}

func (s *Store) scopedRecordsQuery(ctx context.Context, sourceID string, jobID uint64) (jobQueryResolution, error) {
	if jobID == 0 {
		q := s.DB.WithContext(ctx).Model(&SourceRecord{}).Where("source_records.is_current = ?", true)
		if sourceID != "" {
			q = q.Where("source_records.source_id = ?", sourceID)
		}
		if caller, limited := contract.CallerFromContext(ctx); limited {
			q = q.Where(`EXISTS (SELECT 1 FROM connector_versions AS v
				WHERE v.source_id = source_records.source_id AND v.version = source_records.connector_version
				AND COALESCE(LOWER(v.auth_profile_ref), '') IN ?)`, caller.AllowedProfiles)
		}
		return jobQueryResolution{
			Query:      q,
			SelectCols: "source_records.id, source_records.source_id, source_records.payload_json, source_records.snapshot_ref, source_records.provenance, source_records.source_url",
		}, nil
	}

	var hitProbe []uint64
	if err := s.DB.WithContext(ctx).Model(&JobRecordHit{}).
		Where("job_id = ?", jobID).Limit(1).Pluck("id", &hitProbe).Error; err != nil {
		return jobQueryResolution{}, err
	}
	if len(hitProbe) > 0 {
		q := s.DB.WithContext(ctx).Model(&SourceRecord{}).
			Joins("INNER JOIN job_record_hits ON job_record_hits.record_id = source_records.id AND job_record_hits.job_id = ?", jobID)
		if sourceID != "" {
			q = q.Where("source_records.source_id = ?", sourceID)
		}
		return jobQueryResolution{
			Query:      q,
			SelectCols: "source_records.id, source_records.source_id, source_records.payload_json, job_record_hits.snapshot_ref AS snapshot_ref, job_record_hits.provenance AS provenance, source_records.source_url",
		}, nil
	}

	var directProbe []uint64
	qDirect := s.DB.WithContext(ctx).Model(&SourceRecord{}).Where("source_records.job_id = ?", jobID)
	if sourceID != "" {
		qDirect = qDirect.Where("source_records.source_id = ?", sourceID)
	}
	if err := qDirect.Limit(1).Pluck("id", &directProbe).Error; err != nil {
		return jobQueryResolution{}, err
	}

	hasTasksTable := s.DB.WithContext(ctx).Migrator().HasTable("crawl_tasks")
	legacyUntracked := false
	if hasTasksTable {
		var row struct {
			HitsTracked bool `gorm:"column:hits_tracked"`
		}
		if err := s.DB.WithContext(ctx).Table("crawl_tasks").
			Select("hits_tracked").Where("id = ?", jobID).Take(&row).Error; err == nil && !row.HitsTracked {
			legacyUntracked = true
		}
	}

	if len(directProbe) > 0 {
		notice := ""
		if legacyUntracked {
			notice = "legacy_partial_history: reading rows created by pre-upgrade job without job_record_hits; skipped unchanged overlaps cannot be isolated."
		}
		return jobQueryResolution{
			Query:      qDirect,
			SelectCols: "source_records.id, source_records.source_id, source_records.payload_json, source_records.snapshot_ref, source_records.provenance, source_records.source_url",
			Notice:     notice,
		}, nil
	}
	if legacyUntracked {
		return jobQueryResolution{
			Notice:        "legacy_unreconstructable: pre-upgrade job recorded 0 newly inserted rows without job_record_hits; exact historical snapshot cannot be reconstructed.",
			Unreconstruct: true,
		}, nil
	}
	return jobQueryResolution{
		Query:      qDirect,
		SelectCols: "source_records.id, source_records.source_id, source_records.payload_json, source_records.snapshot_ref, source_records.provenance, source_records.source_url",
	}, nil
}

// DeliverReceipt returns a lightweight (<1KB) delivery receipt with total count,
// field schema, at most 2 compact truncated samples, export links, and snapshot URLs
// without dumping bulk raw records into host agent context.
func (s *Store) DeliverReceipt(ctx context.Context, sourceID string, jobID uint64, baseURL string) (DeliveredPage, error) {
	scope, err := s.scopedRecordsQuery(ctx, sourceID, jobID)
	if err != nil {
		return DeliveredPage{}, err
	}
	if scope.Unreconstruct {
		return DeliveredPage{
			SourceID: sourceID,
			JobID:    jobID,
			Mode:     "receipt",
			Records:  []map[string]any{},
			Summary:  scope.Notice,
		}, nil
	}
	var total int64
	if err := scope.Query.Count(&total).Error; err != nil {
		return DeliveredPage{}, err
	}
	var rows []SourceRecord
	if err := scope.Query.Select(scope.SelectCols).Order("source_records.id ASC").Limit(DefaultReceiptSampleRows).Find(&rows).Error; err != nil {
		return DeliveredPage{}, err
	}
	page := DeliveredPage{
		SourceID:   sourceID,
		JobID:      jobID,
		Mode:       "receipt",
		Total:      total,
		Records:    make([]map[string]any, 0, len(rows)),
		ExportURLs: buildExportURLs(baseURL, sourceID, jobID),
	}
	fieldSet := make(map[string]bool)
	seenRefs := make(map[string]bool)
	for _, r := range rows {
		obj := decodePayloadMap(r.PayloadJSON)
		compact := make(map[string]any, len(obj)+2)
		for k, v := range obj {
			fieldSet[k] = true
			compact[k] = truncateFieldValue(v, DefaultReceiptFieldChars)
		}
		if r.SnapshotRef != "" {
			compact["_snapshot_ref"] = r.SnapshotRef
			if !seenRefs[r.SnapshotRef] {
				seenRefs[r.SnapshotRef] = true
				page.SnapshotURLs = append(page.SnapshotURLs, formatSnapshotURL(baseURL, r.SnapshotRef))
			}
		} else if r.Provenance == "unmatched" {
			compact["_provenance"] = "unmatched"
		}
		page.Records = append(page.Records, compact)
	}
	for k := range fieldSet {
		page.Fields = append(page.Fields, k)
	}
	sort.Strings(page.Fields)
	page.Returned = len(page.Records)
	if total > int64(page.Returned) {
		page.Summary = fmt.Sprintf("Cleaned and persisted %d records (%d sample rows shown). Use gorelay_run_source with filter, fields, group_by, order_by, limit, or export_format=\"csv\" to slice results without downloading raw bulk data, or read export_urls.", total, page.Returned)
	}
	if scope.Notice != "" {
		if page.Summary != "" {
			page.Summary = scope.Notice + " " + page.Summary
		} else {
			page.Summary = scope.Notice
		}
	}
	return page, nil
}

// PackRecordsToBudget packs serialized records under maxBytes/maxRows limits for MCP responses.
func PackRecordsToBudget(rows []SourceRecord, maxBytes, pageSize int, baseURL string) DeliveredPage {
	if maxBytes <= 0 {
		maxBytes = DefaultMCPResponseMaxBytes
	}
	if pageSize <= 0 {
		pageSize = DefaultMCPPageSize
	}
	page := DeliveredPage{Records: []map[string]any{}}
	seenRefs := make(map[string]bool)
	bytesUsed := 256 // reserve header metadata budget

	for i, rec := range rows {
		if i >= pageSize {
			if i > 0 {
				page.NextCursor = strconv.FormatUint(rows[i-1].ID, 10)
			}
			break
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(rec.PayloadJSON), &obj); err != nil {
			obj = map[string]any{"raw": rec.PayloadJSON}
		}
		if rec.SnapshotRef != "" {
			obj["_snapshot_ref"] = rec.SnapshotRef
		} else if rec.Provenance == "unmatched" {
			obj["_provenance"] = "unmatched"
		}
		rowBytes, _ := json.Marshal(obj)
		if bytesUsed+len(rowBytes) > maxBytes && len(page.Records) > 0 {
			page.TruncatedToBudget = true
			page.NextCursor = strconv.FormatUint(rows[i-1].ID, 10)
			break
		}
		bytesUsed += len(rowBytes) + 2
		page.Records = append(page.Records, obj)
		if rec.SnapshotRef != "" && !seenRefs[rec.SnapshotRef] {
			seenRefs[rec.SnapshotRef] = true
			page.SnapshotURLs = append(page.SnapshotURLs, formatSnapshotURL(baseURL, rec.SnapshotRef))
		}
	}
	page.Returned = len(page.Records)
	return page
}

func (s *Store) DeliverRecordsPage(ctx context.Context, sourceID string, jobID uint64, cursor string, maxBytes, pageSize int, baseURL string) (DeliveredPage, error) {
	if pageSize <= 0 || pageSize > DefaultMCPPageSize {
		pageSize = DefaultMCPPageSize
	}
	scope, err := s.scopedRecordsQuery(ctx, sourceID, jobID)
	if err != nil {
		return DeliveredPage{}, err
	}
	if scope.Unreconstruct {
		return DeliveredPage{
			SourceID: sourceID,
			JobID:    jobID,
			Mode:     "page",
			Records:  []map[string]any{},
			Summary:  scope.Notice,
		}, nil
	}
	var total int64
	if err := scope.Query.Count(&total).Error; err != nil {
		return DeliveredPage{}, err
	}
	q := scope.Query
	if cursor != "" {
		afterID, err := strconv.ParseUint(cursor, 10, 64)
		if err != nil {
			return DeliveredPage{}, fmt.Errorf("invalid cursor %q", cursor)
		}
		q = q.Where("source_records.id > ?", afterID)
	}
	var rows []SourceRecord
	if err := q.Select(scope.SelectCols).Order("source_records.id ASC").Limit(pageSize + 1).Find(&rows).Error; err != nil {
		return DeliveredPage{}, err
	}
	page := PackRecordsToBudget(rows, maxBytes, pageSize, baseURL)
	page.SourceID = sourceID
	page.JobID = jobID
	page.Mode = "page"
	page.Total = total
	page.ExportURLs = buildExportURLs(baseURL, sourceID, jobID)
	if page.NextCursor == "" && len(rows) > page.Returned && page.Returned > 0 {
		page.NextCursor = strconv.FormatUint(rows[page.Returned-1].ID, 10)
	}
	if total > int64(page.Returned) {
		page.Summary = fmt.Sprintf("Returned %d of %d records (truncated to MCP budget); pass next_cursor for more.", page.Returned, total)
	}
	if scope.Notice != "" {
		if page.Summary != "" {
			page.Summary = scope.Notice + " " + page.Summary
		} else {
			page.Summary = scope.Notice
		}
	}
	return page, nil
}

// SearchEvidence runs scoped BM25 retrieval over snapshot_blobs or pages compact archived excerpts by ref.
func (s *Store) SearchEvidence(ctx context.Context, sourceIDs []string, query, snapshotRef, cursor string, pageSize int, baseURL string) (EvidencePage, error) {
	if pageSize <= 0 {
		pageSize = 5
	} else if pageSize > 10 {
		pageSize = 10
	}
	if snapshotRef != "" {
		var blob SnapshotBlob
		if err := s.DB.WithContext(ctx).First(&blob, "snapshot_ref = ?", snapshotRef).Error; err != nil {
			return EvidencePage{}, err
		}
		full, err := readSnapshotText(blob)
		if err != nil {
			return EvidencePage{}, err
		}
		return sliceSnapshotText(blob, full, cursor, 1200, baseURL), nil
	}
	if len(sourceIDs) == 0 {
		return EvidencePage{}, fmt.Errorf("source_ids or snapshot_ref is required for deterministic evidence search")
	}
	normalized := normalizeSourceIDs(sourceIDs)
	if len(normalized) == 0 {
		return EvidencePage{}, fmt.Errorf("source_ids or snapshot_ref is required for deterministic evidence search")
	}
	entry, err := s.loadEvidenceIndex(ctx, normalized)
	if err != nil {
		return EvidencePage{}, err
	}
	if entry == nil || len(entry.blobs) == 0 {
		return EvidencePage{Entries: []EvidenceHit{}}, nil
	}
	return rankCachedEvidence(entry, query, cursor, pageSize, baseURL), nil
}

func normalizeSourceIDs(sourceIDs []string) []string {
	seen := make(map[string]struct{}, len(sourceIDs))
	out := make([]string, 0, len(sourceIDs))
	for _, raw := range sourceIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func (s *Store) loadEvidenceIndex(ctx context.Context, normalized []string) (*cachedEvidenceIndex, error) {
	var stampRow struct {
		Cnt    int64          `gorm:"column:cnt"`
		MaxJob sql.NullInt64  `gorm:"column:max_job"`
		MaxRef sql.NullString `gorm:"column:max_ref"`
		MaxAt  sql.NullString `gorm:"column:max_at"`
	}
	if err := s.DB.WithContext(ctx).Model(&SnapshotBlob{}).
		Select("COUNT(*) AS cnt, MAX(job_id) AS max_job, MAX(snapshot_ref) AS max_ref, MAX(fetched_at) AS max_at").
		Where("source_id IN ?", normalized).
		Scan(&stampRow).Error; err != nil {
		return nil, err
	}
	if stampRow.Cnt == 0 {
		return nil, nil
	}
	scopeKey := strings.Join(normalized, "\x00")
	stamp := fmt.Sprintf("%d|%d|%s|%s", stampRow.Cnt, stampRow.MaxJob.Int64, stampRow.MaxRef.String, stampRow.MaxAt.String)

	s.bm25Mu.RLock()
	if cached := s.bm25Cache[scopeKey]; cached != nil && cached.stamp == stamp {
		s.bm25Mu.RUnlock()
		return cached, nil
	}
	s.bm25Mu.RUnlock()

	mu := s.sourceLoadLock("bm25:" + scopeKey)
	mu.Lock()
	defer mu.Unlock()

	s.bm25Mu.RLock()
	if cached := s.bm25Cache[scopeKey]; cached != nil && cached.stamp == stamp {
		s.bm25Mu.RUnlock()
		return cached, nil
	}
	s.bm25Mu.RUnlock()

	limit := DefaultEvidenceIndexLimit
	if s != nil && s.MaxEvidenceBlobs > 0 {
		limit = s.MaxEvidenceBlobs
	}
	var blobs []SnapshotBlob
	if err := s.DB.WithContext(ctx).Where("source_id IN ?", normalized).Order("fetched_at DESC").Limit(limit).Find(&blobs).Error; err != nil {
		return nil, err
	}
	entry := buildCachedEvidenceIndex(stamp, normalized, blobs)

	s.bm25Mu.Lock()
	if s.bm25Cache == nil {
		s.bm25Cache = make(map[string]*cachedEvidenceIndex, 8)
	}
	if len(s.bm25Cache) >= 32 {
		for k := range s.bm25Cache {
			delete(s.bm25Cache, k)
			break
		}
	}
	s.bm25Cache[scopeKey] = entry
	s.bm25Mu.Unlock()
	return entry, nil
}

func buildCachedEvidenceIndex(stamp string, sourceIDs []string, blobs []SnapshotBlob) *cachedEvidenceIndex {
	docs := make([]knowledge.LexicalDocument, 0, len(blobs))
	byRef := make(map[string]SnapshotBlob, len(blobs))
	for _, b := range blobs {
		byRef[b.SnapshotRef] = b
		docs = append(docs, knowledge.LexicalDocument{ID: b.SnapshotRef, Text: b.Title + "\n" + b.PlainExcerpt})
	}
	return &cachedEvidenceIndex{
		stamp:     stamp,
		sourceIDs: sourceIDs,
		blobs:     blobs,
		byRef:     byRef,
		index:     knowledge.BuildLexicalIndex(docs),
	}
}

func RankEvidenceBlobs(blobs []SnapshotBlob, query, cursor string, pageSize int, baseURL string) EvidencePage {
	if len(blobs) == 0 {
		return EvidencePage{Entries: []EvidenceHit{}}
	}
	entry := buildCachedEvidenceIndex("", nil, blobs)
	return rankCachedEvidence(entry, query, cursor, pageSize, baseURL)
}

func rankCachedEvidence(entry *cachedEvidenceIndex, query, cursor string, pageSize int, baseURL string) EvidencePage {
	if entry == nil || len(entry.blobs) == 0 {
		return EvidencePage{Entries: []EvidenceHit{}}
	}
	offset := 0
	if cursor != "" {
		if parsed, err := strconv.Atoi(cursor); err == nil && parsed >= 0 {
			offset = parsed
		}
	}

	trimmedQuery := strings.TrimSpace(query)
	if trimmedQuery == "" {
		total := len(entry.blobs)
		if offset >= total {
			return EvidencePage{Entries: []EvidenceHit{}, Total: total}
		}
		end := min(total, offset+pageSize)
		entries := make([]EvidenceHit, 0, end-offset)
		for _, b := range entry.blobs[offset:end] {
			entries = append(entries, EvidenceHit{
				SnapshotRef: b.SnapshotRef, SourceID: b.SourceID, SourceURL: b.SourceURL, Title: b.Title,
				Snippet: centeredSnippet(b.PlainExcerpt, "", 320), SnapshotURL: formatSnapshotURL(baseURL, b.SnapshotRef), FetchedAt: b.FetchedAt,
			})
		}
		page := EvidencePage{Entries: entries, Total: total}
		if end < total {
			page.NextCursor = strconv.Itoa(end)
		}
		return page
	}

	hits := entry.index.Search(trimmedQuery, len(entry.blobs))
	total := len(hits)
	if offset >= total {
		return EvidencePage{Entries: []EvidenceHit{}, Total: total}
	}
	end := min(total, offset+pageSize)
	entries := make([]EvidenceHit, 0, end-offset)
	for _, h := range hits[offset:end] {
		b := entry.byRef[h.ID]
		entries = append(entries, EvidenceHit{
			SnapshotRef: b.SnapshotRef, SourceID: b.SourceID, SourceURL: b.SourceURL, Title: b.Title,
			Snippet: centeredSnippet(b.PlainExcerpt, trimmedQuery, 320), SnapshotURL: formatSnapshotURL(baseURL, b.SnapshotRef),
			FetchedAt: b.FetchedAt, Score: h.Score,
		})
	}
	page := EvidencePage{Entries: entries, Total: total}
	if end < total {
		page.NextCursor = strconv.Itoa(end)
	}
	return page
}

func readSnapshotText(blob SnapshotBlob) (string, error) {
	if blob.GzipPath == "" {
		return blob.PlainExcerpt, nil
	}
	raw, err := readSnapshotBody(blob.GzipPath, blob.SnapshotRef)
	if err != nil {
		return "", err
	}
	return SanitizeText(raw), nil
}

func readSnapshotBody(path, ref string) (string, error) {
	f, err := os.Open(filepath.FromSlash(path))
	if err != nil {
		return "", fmt.Errorf("open snapshot gzip %s: %w", ref, err)
	}
	defer f.Close()
	return decodeSnapshotBody(f, ref)
}

func decodeSnapshotBody(compressed io.Reader, ref string) (string, error) {
	zr, err := gzip.NewReader(compressed)
	if err != nil {
		return "", fmt.Errorf("decode snapshot gzip %s: %w", ref, err)
	}
	defer zr.Close()
	raw, err := io.ReadAll(io.LimitReader(zr, 6*1024*1024))
	if err != nil {
		return "", fmt.Errorf("read snapshot gzip %s: %w", ref, err)
	}
	if len(ref) == 64 {
		sum := sha256.Sum256(raw)
		if got := hex.EncodeToString(sum[:]); !strings.EqualFold(got, ref) {
			return "", fmt.Errorf("snapshot %s checksum mismatch: got %s", ref, got)
		}
	}
	return string(raw), nil
}

func sliceSnapshotText(blob SnapshotBlob, fullText, cursor string, chunkRunes int, baseURL string) EvidencePage {
	runes := []rune(fullText)
	offset := 0
	if cursor != "" {
		if parsed, err := strconv.Atoi(cursor); err == nil && parsed >= 0 {
			offset = parsed
		}
	}
	if offset >= len(runes) {
		return EvidencePage{Entries: []EvidenceHit{}, Total: 0}
	}
	end := min(len(runes), offset+chunkRunes)
	page := EvidencePage{
		Total: 1,
		Entries: []EvidenceHit{{
			SnapshotRef: blob.SnapshotRef,
			SourceID:    blob.SourceID,
			SourceURL:   blob.SourceURL,
			Title:       blob.Title,
			Snippet:     string(runes[offset:end]),
			SnapshotURL: formatSnapshotURL(baseURL, blob.SnapshotRef),
			FetchedAt:   blob.FetchedAt,
		}},
	}
	if end < len(runes) {
		page.NextCursor = strconv.Itoa(end)
	}
	return page
}

func centeredSnippet(text, query string, maxRunes int) string {
	runes := []rune(text)
	if len(runes) <= maxRunes {
		return text
	}
	terms := knowledge.LexicalTerms(query)
	lower := strings.ToLower(text)
	byteIdx := 0
	for _, t := range terms {
		if pos := strings.Index(lower, t); pos > 0 {
			byteIdx = pos
			break
		}
	}
	runePos := len([]rune(text[:byteIdx]))
	start := max(0, runePos-maxRunes/3)
	end := min(len(runes), start+maxRunes)
	return string(runes[start:end])
}

func formatSnapshotURL(baseURL, ref string) string {
	if baseURL == "" {
		return "/evidence?ref=" + ref
	}
	return strings.TrimRight(baseURL, "/") + "/evidence?ref=" + ref
}

func extractTitle(raw string) string {
	head := raw
	if len(head) > 16384 {
		head = head[:16384]
	}
	m := reTitleTag.FindStringSubmatch(head)
	if len(m) < 2 {
		return ""
	}
	title := SanitizeText(m[1])
	if len(title) > 250 {
		return title[:250]
	}
	return title
}
