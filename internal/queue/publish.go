package queue

import (
	"context"
	"fmt"

	"gorelay/internal/config"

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

// PublishTasksBatch pipelines multiple XADD calls in a single Redis round-trip.
func PublishTasksBatch(ctx context.Context, taskIDs []uint64) ([]string, error) {
	if Client == nil {
		return nil, fmt.Errorf("redis client is not initialized")
	}
	if len(taskIDs) == 0 {
		return nil, nil
	}
	streamName := config.Get().Redis.Stream
	pipe := Client.Pipeline()
	cmds := make([]*redis.StringCmd, len(taskIDs))
	for i, taskID := range taskIDs {
		cmds[i] = pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: streamName,
			Values: map[string]any{"task_id": taskID},
		})
	}
	_, execErr := pipe.Exec(ctx)
	ids := make([]string, len(taskIDs))
	for i, cmd := range cmds {
		id, err := cmd.Result()
		if err != nil {
			return ids[:i], fmt.Errorf("publish task %d: %w", taskIDs[i], err)
		}
		ids[i] = id
	}
	if execErr != nil {
		return ids, fmt.Errorf("pipeline publish tasks: %w", execErr)
	}
	return ids, nil
}
