package queue

import (
	"context"
	"fmt"

	"gorelay/internal/config"
	taskmodel "gorelay/internal/task"

	"github.com/redis/go-redis/v9"
)

func PublishTask(ctx context.Context, taskID uint64) (string, error) {
	if Client == nil {
		return "", fmt.Errorf("redis client is not initialized")
	}

	streamName := config.Get().Redis.Stream
	messageID, err := Client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamName,
		Values: map[string]any{
			"task_id": taskID,
		},
	}).Result()
	if err != nil {
		return "", fmt.Errorf("publish task: %w", err)
	}
	return messageID, nil
}

// PublishTaskDispatches pipelines generation-tagged wake-ups in a single Redis round-trip.
func PublishTaskDispatches(ctx context.Context, outboxes []taskmodel.TaskOutbox) ([]string, error) {
	if Client == nil {
		return nil, fmt.Errorf("redis client is not initialized")
	}
	if len(outboxes) == 0 {
		return nil, nil
	}
	streamName := config.Get().Redis.Stream
	pipe := Client.Pipeline()
	cmds := make([]*redis.StringCmd, len(outboxes))
	for i, outbox := range outboxes {
		cmds[i] = pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: streamName,
			Values: map[string]any{"task_id": outbox.TaskID, "dispatch_attempt": outbox.DispatchAttempt},
		})
	}
	_, execErr := pipe.Exec(ctx)
	ids := make([]string, len(outboxes))
	for i, cmd := range cmds {
		id, err := cmd.Result()
		if err != nil {
			return ids[:i], fmt.Errorf("publish task %d: %w", outboxes[i].TaskID, err)
		}
		ids[i] = id
	}
	if execErr != nil {
		return ids, fmt.Errorf("pipeline publish tasks: %w", execErr)
	}
	return ids, nil
}
