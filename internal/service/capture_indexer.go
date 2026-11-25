package service

import (
	"context"
	"time"

	"go.uber.org/zap"
	"gorelay/internal/pipeline"
)

func RunCaptureIndexer(ctx context.Context, store *pipeline.Store, log *zap.Logger) error {
	const batchSize = 4
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		batchCtx, cancel := context.WithTimeout(ctx, 55*time.Second)
		count, err := store.IndexPendingCaptures(batchCtx, batchSize)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Warn("Index captured responses", zap.Error(err))
		} else if count == batchSize {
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
