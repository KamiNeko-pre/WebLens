package service

import (
	"context"
	"fmt"
	"time"

	"gorelay/internal/queue"
	"gorelay/internal/repository"
)

// PublishPendingTaskOutboxes publishes the task IDs from one bounded Outbox
// batch using Redis pipelining and a single batched MySQL transaction.
// Retries can deliver duplicates and require downstream idempotency.
func PublishPendingTaskOutboxes(ctx context.Context, limit int) (int, error) {
	outboxes, err := repository.ListUnpublishedTaskOutboxes(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("load outbox batch (limit %d): %w", limit, err)
	}
	if len(outboxes) == 0 {
		return 0, nil
	}
	taskIDs := make([]uint64, len(outboxes))
	for i, o := range outboxes {
		taskIDs[i] = o.TaskID
	}
	messageIDs, pubErr := queue.PublishTasksBatch(ctx, taskIDs)
	if len(messageIDs) == 0 && pubErr != nil {
		return 0, fmt.Errorf("publish outbox batch: %w", pubErr)
	}
	items := make([]repository.PublishedOutboxItem, 0, len(messageIDs))
	for i, msgID := range messageIDs {
		items = append(items, repository.PublishedOutboxItem{
			OutboxID:  outboxes[i].ID,
			TaskID:    outboxes[i].TaskID,
			MessageID: msgID,
		})
	}
	publishedCount, markErr := repository.MarkTaskOutboxesPublishedBatch(ctx, items, time.Now())
	if markErr != nil {
		return publishedCount, fmt.Errorf("mark outbox batch published: %w", markErr)
	}
	if pubErr != nil {
		return publishedCount, fmt.Errorf("partial outbox batch publish: %w", pubErr)
	}
	return publishedCount, nil
}
