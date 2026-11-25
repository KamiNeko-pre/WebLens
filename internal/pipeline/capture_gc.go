package pipeline

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// CollectCaptures expires stale pointers and unpinned provenance, then reclaims
// blobs whose last reference disappeared before the grace period.
func (s *Store) CollectCaptures(ctx context.Context, retention, grace time.Duration) error {
	db := s.DB.WithContext(ctx)
	now := time.Now().UTC()
	if err := db.Exec(`DELETE FROM url_snapshot_cache
		WHERE expires_at <= ? ORDER BY expires_at LIMIT 256`, now).Error; err != nil {
		return err
	}
	if err := db.Exec(`DELETE FROM capture_events WHERE fetched_at <= ?
		AND NOT EXISTS (SELECT 1 FROM source_records WHERE snapshot_ref = capture_events.capture_id)
		AND NOT EXISTS (SELECT 1 FROM job_record_hits WHERE snapshot_ref = capture_events.capture_id)
		AND NOT EXISTS (SELECT 1 FROM url_snapshot_cache WHERE latest_capture_id = capture_events.capture_id)
		ORDER BY fetched_at LIMIT 256`, now.Add(-retention)).Error; err != nil {
		return err
	}
	if err := db.Exec(`UPDATE content_blobs AS b SET unreferenced_at = ?
		WHERE unreferenced_at IS NULL AND NOT EXISTS (SELECT 1 FROM capture_events AS c
			WHERE c.auth_profile_id = b.auth_profile_id AND c.content_sha256 = b.content_sha256)
		ORDER BY b.id LIMIT 256`, now).Error; err != nil {
		return err
	}
	cutoff := now.Add(-grace)
	var candidates []uint64
	if err := db.Model(&captureBlob{}).Where("unreferenced_at <= ?", cutoff).
		Order("unreferenced_at ASC, id ASC").Limit(64).Pluck("id", &candidates).Error; err != nil {
		return err
	}
	for _, id := range candidates {
		if err := s.collectCaptureBlob(ctx, id, cutoff); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) collectCaptureBlob(ctx context.Context, id uint64, cutoff time.Time) error {
	return s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var blob captureBlob
		err := tx.Where("id = ? AND unreferenced_at <= ?", id, cutoff).
			Where("(index_state <> ? OR index_lease_until <= UTC_TIMESTAMP(3))", captureIndexProcessing).
			Clauses(clause.Locking{Strength: "UPDATE"}).Take(&blob).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		var references int64
		if err := tx.Model(&CaptureEvent{}).Where("auth_profile_id = ? AND content_sha256 = ?", blob.AuthProfileID, blob.ContentSHA256).
			Count(&references).Error; err != nil {
			return err
		}
		if references != 0 {
			return tx.Model(&blob).Update("unreferenced_at", nil).Error
		}
		if err := s.captureBlobStore().Remove(ctx, blob.ObjectKey); err != nil {
			return err
		}
		if s.CaptureBlobs != nil {
			if err := fileBlobStore(s.SnapshotDir).Remove(ctx, blob.ObjectKey); err != nil {
				return err
			}
		}
		if err := tx.Where("blob_id = ?", blob.ID).Delete(&snapshotChunk{}).Error; err != nil {
			return err
		}
		return tx.Delete(&blob).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}
