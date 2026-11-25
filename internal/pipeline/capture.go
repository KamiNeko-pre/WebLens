package pipeline

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"gorelay/internal/acquisition"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type captureBlob struct {
	ID              uint64     `gorm:"primaryKey;autoIncrement;index:idx_index_claim,priority:3"`
	AuthProfileID   string     `gorm:"size:64;not null;default:'';uniqueIndex:uk_auth_sha,priority:1"`
	ContentSHA256   string     `gorm:"size:64;not null;uniqueIndex:uk_auth_sha,priority:2"`
	ObjectKey       string     `gorm:"not null"`
	ByteSize        int        `gorm:"not null"`
	ContentType     string     `gorm:"size:255"`
	CharsetDecode   bool       `gorm:"not null;default:false"`
	IndexState      uint8      `gorm:"type:tinyint unsigned;not null;default:0;index:idx_index_claim,priority:1"`
	IndexToken      string     `gorm:"size:64;not null;default:''"`
	IndexLeaseUntil *time.Time `gorm:"precision:3;index:idx_index_claim,priority:2"`
	IndexAttempts   uint8      `gorm:"type:tinyint unsigned;not null;default:0"`
	IndexedAt       *time.Time `gorm:"precision:3"`
	UnreferencedAt  *time.Time `gorm:"precision:3;index"`
}

func (captureBlob) TableName() string { return "content_blobs" }

// CaptureEvent records provenance independently of the content hash and the mutable URL cache.
type CaptureEvent struct {
	CaptureID     string    `json:"capture_ref" gorm:"size:36;primaryKey"`
	AuthProfileID string    `json:"-" gorm:"size:64;not null;index:idx_capture_blob"`
	URL           string    `json:"url" gorm:"type:text;not null"`
	FinalURL      string    `json:"final_url" gorm:"type:text;not null"`
	FetchedAt     time.Time `json:"fetched_at" gorm:"precision:6;not null;index"`
	SourceID      string    `json:"source_id,omitempty" gorm:"size:128;index"`
	JobID         uint64    `json:"job_id,omitempty" gorm:"index"`
	RenderMode    uint8     `json:"render_mode" gorm:"not null"`
	ContentType   string    `json:"-" gorm:"size:255"`
	CharsetDecode bool      `json:"-" gorm:"not null;default:false"`
	ContentSHA256 string    `json:"content_sha256" gorm:"size:64;not null;index:idx_capture_blob"`
}

type urlSnapshotCache struct {
	AuthProfileID   string    `gorm:"size:64;primaryKey"`
	URLHash         string    `gorm:"size:64;primaryKey"`
	RenderMode      uint8     `gorm:"primaryKey;autoIncrement:false"`
	LatestCaptureID string    `gorm:"size:36;not null;index"`
	FetchedAt       time.Time `gorm:"precision:6;not null"`
	ExpiresAt       time.Time `gorm:"precision:6;not null;index"`
}

func (urlSnapshotCache) TableName() string { return "url_snapshot_cache" }

const (
	HTTPCaptureMode    = 1
	BrowserCaptureMode = 2
)

func captureDigest(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }

func prepareCapture(target, profile string, mode uint8, resp acquisition.Response) (CaptureEvent, captureBlob) {
	fetchedAt := resp.Receipt.FetchedAt
	if fetchedAt.IsZero() {
		fetchedAt = time.Now()
	}
	fetchedAt = fetchedAt.UTC().Truncate(time.Microsecond)
	finalURL := resp.Receipt.URL
	if finalURL == "" {
		finalURL = target
	}
	raw := resp.ArchiveBody()
	hash := captureDigest(raw)
	// Generation-qualified key eliminates ABA races against Mark-and-Sweep GC
	// while allowing BlobStore uploads to run outside MySQL transactions.
	key := filepath.ToSlash(filepath.Join("blobs", captureDigest(profile), hash+"-"+rand.Text()+".gz"))
	event := CaptureEvent{
		CaptureID: "cap_" + rand.Text(), AuthProfileID: profile, URL: target, FinalURL: finalURL,
		FetchedAt: fetchedAt, RenderMode: mode, ContentType: resp.Receipt.Headers["content-type"], ContentSHA256: hash,
		CharsetDecode: resp.OriginalBody != nil,
	}
	blob := captureBlob{AuthProfileID: profile, ContentSHA256: hash, ObjectKey: key, ByteSize: len(raw), ContentType: event.ContentType, CharsetDecode: event.CharsetDecode}
	return event, blob
}

// StagedCapture holds an evidence capture whose immutable gzip object has
// already been uploaded (or verified active) outside any MySQL transaction.
type StagedCapture struct {
	Event       CaptureEvent
	Blob        captureBlob
	Body        string
	UploadedKey string
}

func isDuplicateCaptureBlobErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate entry") || strings.Contains(msg, "1062") || strings.Contains(msg, "unique constraint failed")
}

func (s *Store) stageCaptureBlob(ctx context.Context, blob *captureBlob, body string, forceUpload bool) (string, error) {
	if !forceUpload {
		var existing captureBlob
		findErr := s.DB.WithContext(ctx).Select("id, object_key, unreferenced_at").
			Where("auth_profile_id = ? AND content_sha256 = ?", blob.AuthProfileID, blob.ContentSHA256).
			Take(&existing).Error
		if findErr == nil && existing.UnreferencedAt == nil && existing.ObjectKey != "" {
			blob.ObjectKey = existing.ObjectKey
			return "", nil
		}
		if findErr != nil && !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return "", findErr
		}
	}
	if err := s.captureBlobStore().Put(ctx, blob.ObjectKey, body); err != nil {
		return "", err
	}
	return blob.ObjectKey, nil
}

// StageCaptureEvidence uploads non-empty evidence responses to the BlobStore
// before a caller opens a MySQL write transaction.
func (s *Store) StageCaptureEvidence(ctx context.Context, authProfile, fallbackTarget string, evidence []acquisition.Response) ([]StagedCapture, error) {
	staged := make([]StagedCapture, 0, len(evidence))
	for _, ev := range evidence {
		if ev.Body == "" {
			continue
		}
		target := ev.Receipt.RequestedURL
		if target == "" {
			target = ev.Receipt.URL
		}
		if target == "" {
			target = fallbackTarget
		}
		mode := uint8(HTTPCaptureMode)
		if ev.Receipt.Method == "RENDER" {
			mode = BrowserCaptureMode
		}
		event, blob := prepareCapture(target, authProfile, mode, ev)
		raw := ev.ArchiveBody()
		uploadedKey, err := s.stageCaptureBlob(ctx, &blob, raw, false)
		if err != nil {
			s.CleanupStagedCaptures(ctx, staged)
			return nil, err
		}
		staged = append(staged, StagedCapture{Event: event, Blob: blob, Body: raw, UploadedKey: uploadedKey})
	}
	return staged, nil
}

// CleanupStagedCaptures best-effort removes freshly uploaded objects when their
// enclosing MySQL transaction rolls back.
func (s *Store) CleanupStagedCaptures(ctx context.Context, staged []StagedCapture) {
	if len(staged) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, item := range staged {
		if item.UploadedKey != "" {
			_ = s.captureBlobStore().Remove(cleanupCtx, item.UploadedKey)
		}
	}
}

// RemoveRedundantBlobKeys cleans up unused generation objects after a concurrent
// insert won the unique (auth_profile_id, content_sha256) slot.
func (s *Store) RemoveRedundantBlobKeys(ctx context.Context, keys []string) {
	if len(keys) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, key := range keys {
		if key != "" {
			_ = s.captureBlobStore().Remove(cleanupCtx, key)
		}
	}
}

var errCaptureBlobNeedsUpload = errors.New("capture blob vanished before transaction commit")

func (s *Store) attachStagedCaptureTx(ctx context.Context, tx *gorm.DB, event *CaptureEvent, blob *captureBlob, uploadedKey string) (redundantKey string, err error) {
	var existing captureBlob
	findErr := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("auth_profile_id = ? AND content_sha256 = ?", blob.AuthProfileID, blob.ContentSHA256).
		Take(&existing).Error
	if findErr == nil {
		if existing.UnreferencedAt != nil {
			if err := tx.Model(&existing).Update("unreferenced_at", nil).Error; err != nil {
				return "", err
			}
		}
		if uploadedKey != "" && uploadedKey != existing.ObjectKey {
			redundantKey = uploadedKey
		}
		blob.ObjectKey = existing.ObjectKey
	} else if errors.Is(findErr, gorm.ErrRecordNotFound) {
		if uploadedKey == "" {
			return "", errCaptureBlobNeedsUpload
		}
		if err := tx.Create(blob).Error; err != nil {
			return "", err
		}
	} else {
		return "", findErr
	}
	return redundantKey, tx.Create(event).Error
}

func (s *Store) insertCaptureFallback(ctx context.Context, tx *gorm.DB, event *CaptureEvent, blob *captureBlob, body string) error {
	if err := tx.Clauses(clause.OnConflict{DoUpdates: clause.Assignments(map[string]any{
		"unreferenced_at": nil,
	})}).Create(blob).Error; err != nil {
		return err
	}
	var current captureBlob
	if err := tx.Select("object_key").Where("auth_profile_id = ? AND content_sha256 = ?", blob.AuthProfileID, blob.ContentSHA256).Take(&current).Error; err == nil && current.ObjectKey != "" {
		blob.ObjectKey = current.ObjectKey
	}
	if err := s.captureBlobStore().Put(ctx, blob.ObjectKey, body); err != nil {
		return err
	}
	return tx.Create(event).Error
}

func (s *Store) SaveCapture(ctx context.Context, target, profile string, mode uint8, ttl time.Duration, resp acquisition.Response) (CaptureEvent, error) {
	raw := resp.ArchiveBody()
	var uploadedKey string
	for attempt := 0; attempt < 3; attempt++ {
		event, blob := prepareCapture(target, profile, mode, resp)
		if uploadedKey == "" {
			var err error
			uploadedKey, err = s.stageCaptureBlob(ctx, &blob, raw, attempt > 0)
			if err != nil {
				return CaptureEvent{}, err
			}
		} else {
			blob.ObjectKey = uploadedKey
		}
		var redundantKey string
		err := s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var attachErr error
			redundantKey, attachErr = s.attachStagedCaptureTx(ctx, tx, &event, &blob, uploadedKey)
			if attachErr != nil {
				return attachErr
			}
			pointer := urlSnapshotCache{
				AuthProfileID: profile, URLHash: captureDigest(target), RenderMode: mode,
				LatestCaptureID: event.CaptureID, FetchedAt: event.FetchedAt, ExpiresAt: event.FetchedAt.Add(ttl),
			}
			return tx.Clauses(clause.OnConflict{DoUpdates: clause.Set{
				{Column: clause.Column{Name: "latest_capture_id"}, Value: gorm.Expr("IF(VALUES(fetched_at) >= fetched_at, VALUES(latest_capture_id), latest_capture_id)")},
				{Column: clause.Column{Name: "expires_at"}, Value: gorm.Expr("IF(VALUES(fetched_at) >= fetched_at, VALUES(expires_at), expires_at)")},
				{Column: clause.Column{Name: "fetched_at"}, Value: gorm.Expr("GREATEST(VALUES(fetched_at), fetched_at)")},
			}}).Create(&pointer).Error
		})
		if err == nil {
			if redundantKey != "" {
				s.RemoveRedundantBlobKeys(ctx, []string{redundantKey})
			}
			return event, nil
		}
		if errors.Is(err, errCaptureBlobNeedsUpload) || isDuplicateCaptureBlobErr(err) {
			continue
		}
		if uploadedKey != "" {
			s.RemoveRedundantBlobKeys(ctx, []string{uploadedKey})
		}
		return CaptureEvent{}, err
	}
	if uploadedKey != "" {
		s.RemoveRedundantBlobKeys(ctx, []string{uploadedKey})
	}
	return CaptureEvent{}, fmt.Errorf("save capture: exceeded concurrent blob attach retries")
}

func (s *Store) FreshCapture(ctx context.Context, target, profile string, mode uint8) (CaptureEvent, error) {
	var event CaptureEvent
	err := s.DB.WithContext(ctx).
		Joins("JOIN url_snapshot_cache AS p ON p.latest_capture_id = capture_events.capture_id AND p.auth_profile_id = capture_events.auth_profile_id").
		Where("p.auth_profile_id = ? AND p.url_hash = ? AND p.render_mode = ? AND p.expires_at > ?", profile, captureDigest(target), mode, time.Now().UTC()).
		Take(&event).Error
	return event, err
}

func (s *Store) Capture(ctx context.Context, profile, ref string) (CaptureEvent, error) {
	var event CaptureEvent
	err := s.DB.WithContext(ctx).Where("auth_profile_id = ? AND capture_id = ?", profile, ref).Take(&event).Error
	return event, err
}

func (s *Store) CapturesByDigest(ctx context.Context, profile string, digests, sourceIDs []string, limit int) ([]CaptureEvent, error) {
	var events []CaptureEvent
	q := s.DB.WithContext(ctx).Where("auth_profile_id = ? AND content_sha256 IN ?", profile, digests)
	if len(sourceIDs) != 0 {
		q = q.Where("source_id IN ?", sourceIDs)
	}
	err := q.Order("fetched_at DESC, capture_id DESC").Limit(limit).Find(&events).Error
	return events, err
}

func (s *Store) ReadCaptureBody(ctx context.Context, event CaptureEvent) (string, error) {
	var blob captureBlob
	if err := s.DB.WithContext(ctx).Where("auth_profile_id = ? AND content_sha256 = ?", event.AuthProfileID, event.ContentSHA256).Take(&blob).Error; err != nil {
		return "", err
	}
	return s.readCaptureBlob(ctx, blob)
}
