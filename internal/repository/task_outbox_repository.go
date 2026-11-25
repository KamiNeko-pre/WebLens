package repository

import (
	"errors"
	"fmt"
	"strings"
	"time"

	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrInvalidOutboxBatchSize = errors.New("outbox batch size must be positive")

// LockUnpublishedTaskOutboxes reserves a batch until the caller commits the
// delivery receipts. Another publisher can take the next unlocked batch.
func LockUnpublishedTaskOutboxes(tx *gorm.DB, limit int) ([]taskmodel.TaskOutbox, error) {
	if limit <= 0 {
		return nil, ErrInvalidOutboxBatchSize
	}
	var outboxes []taskmodel.TaskOutbox
	err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
		Where("status = ? AND available_at <= UTC_TIMESTAMP(3)", taskmodel.OutboxPending).
		Order("id ASC").Limit(limit).Find(&outboxes).Error
	return outboxes, err
}

func MarkLockedTaskOutboxesPublished(tx *gorm.DB, outboxes []taskmodel.TaskOutbox, publishedAt time.Time) error {
	if len(outboxes) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(outboxes))
	events := make([]taskmodel.TaskEvent, 0, len(outboxes))
	args := make([]any, 0, len(outboxes)*2)
	var caseSQL strings.Builder
	caseSQL.WriteString("CASE id")
	for _, ob := range outboxes {
		ids = append(ids, ob.ID)
		caseSQL.WriteString(" WHEN ? THEN ?")
		args = append(args, ob.ID, ob.MessageID)
		events = append(events, taskmodel.TaskEvent{
			TaskID: ob.TaskID, Stage: taskmodel.EventStagePublished, Level: taskmodel.EventLevelInfo,
			Message: fmt.Sprintf("第 %d 次派发已写入 Redis Stream，消息 ID 为 %s", ob.DispatchAttempt, ob.MessageID),
		})
	}
	caseSQL.WriteString(" END")
	res := tx.Model(&taskmodel.TaskOutbox{}).Where("id IN ? AND status = ?", ids, taskmodel.OutboxPending).
		Updates(map[string]any{
			"status": taskmodel.OutboxPublished, "published_at": publishedAt,
			"message_id": gorm.Expr(caseSQL.String(), args...),
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != int64(len(ids)) {
		return fmt.Errorf("recorded %d of %d reserved deliveries", res.RowsAffected, len(ids))
	}
	return tx.CreateInBatches(&events, 100).Error
}
