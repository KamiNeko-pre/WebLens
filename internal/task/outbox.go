package task

import (
	"time"

	"gorm.io/gorm"
)

const (
	OutboxPending uint8 = iota
	OutboxPublished
)

// TaskOutbox records delivery of one generation of a durable task.
type TaskOutbox struct {
	ID              uint64     `json:"id" gorm:"primaryKey;autoIncrement;index:idx_outbox_poll,priority:3"`
	TaskID          uint64     `json:"task_id" gorm:"not null;uniqueIndex:uk_task_attempt,priority:1"`
	DispatchAttempt uint32     `json:"dispatch_attempt" gorm:"not null;default:1;uniqueIndex:uk_task_attempt,priority:2"`
	Status          uint8      `json:"status" gorm:"type:tinyint unsigned;not null;default:0;index:idx_outbox_poll,priority:1"`
	AvailableAt     time.Time  `json:"available_at" gorm:"type:datetime(3);not null;default:CURRENT_TIMESTAMP(3);index:idx_outbox_poll,priority:2"`
	MessageID       string     `json:"message_id,omitempty" gorm:"type:varchar(128)"`
	PublishedAt     *time.Time `json:"published_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

func (o *TaskOutbox) BeforeCreate(_ *gorm.DB) error {
	if o.AvailableAt.IsZero() {
		o.AvailableAt = time.Now().UTC()
	}
	if o.PublishedAt != nil {
		o.Status = OutboxPublished
	}
	return nil
}
