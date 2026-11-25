package service

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"go.uber.org/zap"
	"gorelay/internal/config"
	"gorelay/internal/queue"
	"gorelay/internal/repository"
	"gorm.io/gorm"
)

// PublishPendingTaskOutboxes publishes the task IDs from one bounded Outbox
// batch using Redis pipelining and a single batched MySQL transaction.
// Retries can deliver duplicates and require downstream idempotency.
func PublishPendingTaskOutboxes(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, repository.ErrInvalidOutboxBatchSize
	}
	var published int
	var publishErr error
	err := repository.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		outboxes, err := repository.LockUnpublishedTaskOutboxes(tx, limit)
		if err != nil || len(outboxes) == 0 {
			return err
		}
		ids, err := queue.PublishTaskDispatches(ctx, outboxes)
		publishErr = err
		for i, id := range ids {
			outboxes[i].MessageID = id
		}
		if err := repository.MarkLockedTaskOutboxesPublished(tx, outboxes[:len(ids)], time.Now().UTC()); err != nil {
			return err
		}
		published = len(ids)
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("publish outbox batch: %w", err)
	}
	return published, publishErr
}

// RunTaskPublisher keeps publishing while its worker (or legacy standalone
// publisher) is running. Failed transactions leave their rows eligible for retry.
func RunTaskPublisher(ctx context.Context, cfg config.PublisherConfig, publish func(context.Context, int) (int, error), log *zap.Logger) error {
	if cfg.BatchSize <= 0 || cfg.PollIntervalMS <= 0 || cfg.BatchTimeoutSeconds <= 0 {
		return fmt.Errorf("publisher batch size, interval and timeout must be positive")
	}
	ticker := time.NewTicker(time.Duration(cfg.PollIntervalMS) * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		batchCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.BatchTimeoutSeconds)*time.Second)
		count, err := publish(batchCtx, cfg.BatchSize)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			log.Error("Outbox batch failed; unpublished rows will be retried", zap.Int("published_count", count), zap.Error(err))
		} else if count >= cfg.BatchSize {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func RunTaskRecovery(ctx context.Context, interval, queuedGrace time.Duration, log *zap.Logger) error {
	if interval <= 0 || queuedGrace <= 0 {
		return fmt.Errorf("task recovery interval and queued grace period must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		batchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		count, err := repository.RecoverTaskDispatches(batchCtx, 100, queuedGrace)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Error("Recover task dispatches", zap.Error(err))
		} else if count > 0 {
			log.Info("Requeued task dispatches", zap.Int("count", count))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
