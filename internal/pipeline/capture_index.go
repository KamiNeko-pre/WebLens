package pipeline

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	captureIndexPending uint8 = iota
	captureIndexProcessing
	captureIndexDone
	captureIndexDead
)

const (
	captureIndexLease       = 60 * time.Second
	captureIndexMaxAttempts = 3
	captureExtractorVersion = "markdown-v1"
	captureChunkRunes       = 2048
	captureChunkStep        = 1024
)

var errCaptureIndexClaimLost = errors.New("capture index claim lost")

type snapshotChunk struct {
	BlobID           uint64 `gorm:"primaryKey;autoIncrement:false"`
	Ordinal          int    `gorm:"primaryKey;autoIncrement:false"`
	StartRune        int    `gorm:"not null"`
	ExtractorVersion string `gorm:"size:32;not null"`
	Body             string `gorm:"type:mediumtext;not null"`
}

func (snapshotChunk) TableName() string { return "snapshot_chunks" }

// SearchCaptures returns ranked candidates. The caller verifies the query against the archived bytes.
func (s *Store) SearchCaptures(ctx context.Context, profile, literal string, sourceIDs []string, limit int) ([]CaptureEvent, error) {
	base := s.DB.WithContext(ctx).Table("capture_events AS c").Select("c.*").
		Joins("JOIN content_blobs AS b ON b.auth_profile_id = c.auth_profile_id AND b.content_sha256 = c.content_sha256").
		Where("c.auth_profile_id = ? AND b.index_state = ?", profile, captureIndexDone).
		Order("c.fetched_at DESC, c.capture_id DESC").Limit(limit)
	if len(sourceIDs) != 0 {
		base = base.Where("c.source_id IN ?", sourceIDs)
	}
	var events []CaptureEvent
	var term string
	for _, word := range strings.FieldsFunc(literal, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) }) {
		if utf8.RuneCountInString(word) > utf8.RuneCountInString(term) {
			term = word
		}
	}
	if utf8.RuneCountInString(term) >= 2 && s.DB.Dialector.Name() == "mysql" {
		chunks := s.DB.WithContext(ctx).Model(&snapshotChunk{}).Select("blob_id").
			Where("MATCH(body) AGAINST(? IN BOOLEAN MODE)", term)
		err := base.Session(&gorm.Session{}).Where("b.id IN (?)", chunks).Find(&events).Error
		if err != nil || len(events) != 0 {
			return events, err
		}
	}
	if literal != "" {
		// Short, punctuation-only, or multi-term literals may not match a single
		// contiguous substring in SQLite/LIKE fallback; require the longest token
		// when multiple whitespace-separated terms are given.
		needle := literal
		if term != "" && len(strings.Fields(literal)) > 1 {
			needle = term
		}
		chunks := s.DB.WithContext(ctx).Model(&snapshotChunk{}).Select("blob_id").Where("body LIKE ? ESCAPE '='", "%"+strings.NewReplacer("=", "==", "%", "=%", "_", "=_").Replace(needle)+"%")
		base = base.Where("b.id IN (?)", chunks)
	}
	err := base.Find(&events).Error
	return events, err
}

func (s *Store) claimCaptureIndex(ctx context.Context, limit int) ([]captureBlob, error) {
	var claimed []captureBlob
	err := s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var now time.Time
		if err := tx.Raw("SELECT UTC_TIMESTAMP(3)").Row().Scan(&now); err != nil {
			return err
		}
		var pending []captureBlob
		if err := tx.Where("index_state = ? OR (index_state = ? AND index_lease_until <= ?)",
			captureIndexPending, captureIndexProcessing, now).
			Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Order("id ASC").Limit(limit).Find(&pending).Error; err != nil {
			return err
		}
		for _, blob := range pending {
			if blob.IndexAttempts >= captureIndexMaxAttempts {
				if err := tx.Model(&blob).Updates(map[string]any{
					"index_state": captureIndexDead, "index_token": "", "index_lease_until": nil,
				}).Error; err != nil {
					return err
				}
				continue
			}
			blob.IndexToken = rand.Text()
			if err := tx.Model(&blob).Updates(map[string]any{
				"index_state": captureIndexProcessing, "index_token": blob.IndexToken,
				"index_lease_until": now.Add(captureIndexLease), "index_attempts": blob.IndexAttempts + 1,
			}).Error; err != nil {
				return err
			}
			claimed = append(claimed, blob)
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return claimed, err
}

func captureIndexOwnership(tx *gorm.DB, claim captureBlob) *gorm.DB {
	return tx.Model(&captureBlob{}).Where(
		"id = ? AND index_state = ? AND index_token = ? AND index_lease_until > UTC_TIMESTAMP(3)",
		claim.ID, captureIndexProcessing, claim.IndexToken,
	)
}

func (s *Store) completeCaptureIndex(ctx context.Context, claim captureBlob, chunks []snapshotChunk) error {
	return s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		update := captureIndexOwnership(tx, claim).Updates(map[string]any{
			"index_state": captureIndexDone, "index_token": "", "index_lease_until": nil,
			"indexed_at": gorm.Expr("UTC_TIMESTAMP(3)"),
		})
		if update.Error != nil {
			return update.Error
		}
		if update.RowsAffected != 1 {
			return errCaptureIndexClaimLost
		}
		if err := tx.Where("blob_id = ?", claim.ID).Delete(&snapshotChunk{}).Error; err != nil {
			return err
		}
		if len(chunks) == 0 {
			return nil
		}
		return tx.CreateInBatches(chunks, 100).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func (s *Store) failCaptureIndex(ctx context.Context, claim captureBlob) error {
	update := captureIndexOwnership(s.DB.WithContext(ctx), claim).Updates(map[string]any{
		"index_state":       gorm.Expr("CASE WHEN index_attempts >= ? THEN ? ELSE ? END", captureIndexMaxAttempts, captureIndexDead, captureIndexPending),
		"index_token":       "",
		"index_lease_until": nil,
	})
	if update.Error != nil {
		return update.Error
	}
	if update.RowsAffected != 1 {
		return errCaptureIndexClaimLost
	}
	return nil
}

func makeSnapshotChunks(blobID uint64, text string) []snapshotChunk {
	runes := []rune(text)
	chunks := make([]snapshotChunk, 0, (len(runes)+captureChunkStep-1)/captureChunkStep)
	for start := 0; start < len(runes); start += captureChunkStep {
		end := min(start+captureChunkRunes, len(runes))
		chunks = append(chunks, snapshotChunk{
			BlobID: blobID, Ordinal: len(chunks), StartRune: start, ExtractorVersion: captureExtractorVersion,
			Body: string(runes[start:end]),
		})
		if end == len(runes) {
			break
		}
	}
	return chunks
}

// IndexPendingCaptures builds derived chunks outside the lease claim transaction.
func (s *Store) IndexPendingCaptures(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 64 {
		return 0, fmt.Errorf("capture index batch size must be between 1 and 64")
	}
	claims, err := s.claimCaptureIndex(ctx, limit)
	if err != nil {
		return 0, err
	}
	var failures []error
	completed := 0
	for _, claim := range claims {
		if err := ctx.Err(); err != nil {
			return completed, err
		}
		body, err := s.readCaptureBlob(ctx, claim)
		if err == nil {
			text, _ := RenderCaptureBody(body, CaptureEvent{ContentType: claim.ContentType, CharsetDecode: claim.CharsetDecode})
			err = s.completeCaptureIndex(ctx, claim, makeSnapshotChunks(claim.ID, text))
			if err == nil {
				completed++
			}
		}
		if err != nil && !errors.Is(err, errCaptureIndexClaimLost) {
			statusErr := s.failCaptureIndex(ctx, claim)
			if !errors.Is(statusErr, errCaptureIndexClaimLost) {
				failures = append(failures, fmt.Errorf("index capture blob %d: %w", claim.ID, errors.Join(err, statusErr)))
			}
		}
	}
	return completed, errors.Join(failures...)
}
