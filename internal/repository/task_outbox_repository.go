package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type PublishedOutboxItem struct {
	OutboxID  uint64
	TaskID    uint64
	MessageID string
}

var (
	ErrInvalidOutboxBatchSize = errors.New("outbox batch size must be positive")
	ErrOutboxAlreadyPublished = errors.New("task outbox was already published")
)

// ListUnpublishedTaskOutboxes returns a stable batch of records that still
// need Redis delivery.
func ListUnpublishedTaskOutboxes(
	ctx context.Context,
	limit int,
) ([]taskmodel.TaskOutbox, error) {
	if limit <= 0 {
		return nil, ErrInvalidOutboxBatchSize
	}
	var outboxes []taskmodel.TaskOutbox
	if err := DB.WithContext(ctx).Where("published_at IS NULL").Order("id ASC").Limit(limit).Find(&outboxes).Error; err != nil {
		return nil, fmt.Errorf("list unpublished task outboxes: %w", err)
	}
	return outboxes, nil
}

// MarkTaskOutboxPublished records one successful XADD. The compare-and-set
// update prevents simultaneous Publisher instances from both marking the same
// row as newly published.
func MarkTaskOutboxPublished(
	ctx context.Context,
	outboxID uint64,
	messageID string,
	publishedAt time.Time,
) error {
	if outboxID == 0 {
		return fmt.Errorf("outbox ID must be positive")
	}
	if messageID == "" {
		return fmt.Errorf("message ID must not be empty")
	}

	updates := map[string]any{
		"message_id":   messageID,
		"published_at": publishedAt,
	}
	result := DB.WithContext(ctx).
		Model(&taskmodel.TaskOutbox{}).
		Where("id = ? AND published_at IS NULL", outboxID).
		Updates(updates)
	if result.Error != nil {
		return fmt.Errorf("mark task outbox published: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return ErrOutboxAlreadyPublished
	}
	return nil
}

// MarkTaskOutboxesPublishedBatch marks an entire outbox batch published and records
// published TaskEvents in a single MySQL transaction instead of 2N sequential commits.
func MarkTaskOutboxesPublishedBatch(
	ctx context.Context,
	items []PublishedOutboxItem,
	publishedAt time.Time,
) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}
	var updated int64
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		ids := make([]uint64, len(items))
		byOutboxID := make(map[uint64]PublishedOutboxItem, len(items))
		for i, it := range items {
			ids[i] = it.OutboxID
			byOutboxID[it.OutboxID] = it
		}
		var pendingIDs []uint64
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Model(&taskmodel.TaskOutbox{}).
			Where("id IN ? AND published_at IS NULL", ids).
			Pluck("id", &pendingIDs).Error; err != nil {
			return fmt.Errorf("select pending outboxes for mark: %w", err)
		}
		if len(pendingIDs) == 0 {
			return nil
		}

		var caseSQL strings.Builder
		caseSQL.WriteString("CASE id")
		args := make([]any, 0, len(pendingIDs)*3+1)
		events := make([]taskmodel.TaskEvent, 0, len(pendingIDs))
		for _, id := range pendingIDs {
			it := byOutboxID[id]
			caseSQL.WriteString(" WHEN ? THEN ?")
			args = append(args, it.OutboxID, it.MessageID)
			events = append(events, taskmodel.TaskEvent{
				TaskID:  it.TaskID,
				Stage:   taskmodel.EventStagePublished,
				Level:   taskmodel.EventLevelInfo,
				Message: fmt.Sprintf("已写入 Redis Stream，消息 ID 为 %s", it.MessageID),
			})
		}
		caseSQL.WriteString(" END")

		res := tx.Model(&taskmodel.TaskOutbox{}).
			Where("id IN ? AND published_at IS NULL", pendingIDs).
			Updates(map[string]any{
				"published_at": publishedAt,
				"message_id":   gorm.Expr(caseSQL.String(), args...),
			})
		if res.Error != nil {
			return fmt.Errorf("batch mark task outboxes published: %w", res.Error)
		}
		updated = res.RowsAffected
		if updated > 0 && len(events) > 0 {
			if err := tx.CreateInBatches(&events, 100).Error; err != nil {
				return fmt.Errorf("record published task events: %w", err)
			}
		}
		return nil
	})
	return int(updated), err
}
