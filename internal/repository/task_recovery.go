package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// RecoverTaskDispatches recovers both missing wake-ups and abandoned attempts.
// The previous generation is fenced before the next outbox becomes visible.
func RecoverTaskDispatches(ctx context.Context, limit int, queuedGrace time.Duration) (int, error) {
	if limit <= 0 || queuedGrace <= 0 {
		return 0, fmt.Errorf("task recovery requires a positive batch limit and queued grace period")
	}
	requeued := 0
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var now time.Time
		if err := tx.Raw("SELECT UTC_TIMESTAMP(3)").Row().Scan(&now); err != nil {
			return err
		}
		expired := tx.Where("status = ? AND lease_until <= ?", taskmodel.StatusRunning, now)
		n, err := recoverTaskBatch(tx, expired, now, limit)
		if err != nil {
			return err
		}
		requeued += n
		cutoff := now.Add(-queuedGrace)
		unclaimed := tx.Where("status = ? AND queued_at <= ?", taskmodel.StatusQueued, cutoff).
			Where(`EXISTS (SELECT 1 FROM task_outboxes
				WHERE task_outboxes.task_id = crawl_tasks.id
				  AND task_outboxes.dispatch_attempt = crawl_tasks.dispatch_attempt
				  AND task_outboxes.status = ? AND task_outboxes.published_at <= ?)`,
				taskmodel.OutboxPublished, cutoff)
		n, err = recoverTaskBatch(tx, unclaimed, now, limit)
		requeued += n
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("recover task dispatches: %w", err)
	}
	return requeued, nil
}

func recoverTaskBatch(tx, condition *gorm.DB, now time.Time, limit int) (int, error) {
	var tasks []taskmodel.CrawlTask
	if err := condition.Select("id, status, dispatch_attempt, cancelled").
		Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
		Order("id ASC").Limit(limit).Find(&tasks).Error; err != nil {
		return 0, err
	}
	requeued := 0
	for _, task := range tasks {
		updates := map[string]any{"run_token": "", "lease_until": nil}
		if task.Cancelled {
			updates["status"] = taskmodel.StatusCancelled
			updates["finished_at"] = now
			updates["inflight_dedup_key"] = nil
			if err := tx.Model(&task).Updates(updates).Error; err != nil {
				return 0, err
			}
			continue
		}
		next := task.DispatchAttempt + 1
		updates["dispatch_attempt"] = next
		updates["status"] = taskmodel.StatusQueued
		updates["queued_at"] = now
		updates["started_at"] = nil
		if task.Status == taskmodel.StatusRunning {
			updates["retry_count"] = gorm.Expr("retry_count + 1")
		}
		if err := tx.Model(&task).Updates(updates).Error; err != nil {
			return 0, err
		}
		ob := taskmodel.TaskOutbox{TaskID: task.ID, DispatchAttempt: next, AvailableAt: now}
		if err := tx.Create(&ob).Error; err != nil {
			return 0, err
		}
		requeued++
	}
	return requeued, nil
}
