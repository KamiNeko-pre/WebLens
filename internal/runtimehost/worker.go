package runtimehost

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.uber.org/zap"
	"gorelay/internal/config"
	"gorelay/internal/connector"
	"gorelay/internal/logger"
	"gorelay/internal/pipeline"
	"gorelay/internal/queue"
	"gorelay/internal/service"
	"gorelay/internal/worker"
)

func runWorker(ctx context.Context, cfg *config.Config, connectorService *connector.Service, store *pipeline.Store) error {
	if cfg.Engine.WorkerCount < 1 || cfg.Engine.LuaTimeout < 1 {
		return fmt.Errorf("worker count and Lua timeout must be positive")
	}
	if err := queue.InitClient(ctx); err != nil {
		return fmt.Errorf("initialize Redis: %w", err)
	}
	defer queue.Close()
	if err := queue.EnsureConsumerGroup(ctx); err != nil {
		return fmt.Errorf("initialize Redis group: %w", err)
	}
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker"
	}

	loops := make([]func(context.Context) error, 0, cfg.Engine.WorkerCount+4)
	for i := 0; i < cfg.Engine.WorkerCount; i++ {
		c := worker.DefaultConfig(cfg.Redis.Stream, cfg.Redis.ConsumerGroup, fmt.Sprintf("%s-%d", hostname, i))
		c.ExecutionTimeout = time.Duration(cfg.Engine.LuaTimeout) * time.Second
		c.ClaimMinIdle = time.Duration(cfg.Redis.ClaimMinIdleMS) * time.Millisecond
		c.ClaimInterval = time.Duration(cfg.Redis.ClaimIntervalMS) * time.Millisecond
		c.DurableDispatch = true
		processor, err := worker.NewProcessor(queue.Client, c, connectorService.ExecuteConnectorTask)
		if err != nil {
			return err
		}
		consumer, err := worker.NewConsumer(queue.Client, c, processor)
		if err != nil {
			return err
		}
		reclaimer, err := worker.NewReclaimer(queue.Client, c, processor)
		if err != nil {
			return err
		}
		w, err := worker.NewService(consumer, reclaimer)
		if err != nil {
			return err
		}
		loops = append(loops, w.Run)
	}
	loops = append(loops,
		func(ctx context.Context) error {
			return service.RunTaskRecovery(ctx, time.Duration(cfg.Redis.ClaimIntervalMS)*time.Millisecond,
				time.Duration(cfg.Redis.QueuedRequeueSec)*time.Second, logger.Log)
		},
		func(ctx context.Context) error {
			return service.RunCaptureIndexer(ctx, store, logger.Log)
		},
		func(ctx context.Context) error {
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
					batch, cancel := context.WithTimeout(ctx, time.Minute)
					err := store.CollectCaptures(batch, 30*24*time.Hour, 24*time.Hour)
					cancel()
					if err != nil && ctx.Err() == nil {
						logger.Log.Warn("Collect expired capture blobs", zap.Error(err))
					}
				}
			}
		},
	)
	if !strings.EqualFold(os.Getenv("GORELAY_EXTERNAL_PUBLISHER"), "true") {
		loops = append(loops, func(ctx context.Context) error {
			return service.RunTaskPublisher(ctx, cfg.Publisher, service.PublishPendingTaskOutboxes, logger.Log)
		})
	}
	if listen := strings.TrimSpace(os.Getenv("GORELAY_CHECKPOINT_LISTEN")); listen != "" && connectorService.Runner != nil {
		loops = append(loops, func(ctx context.Context) error {
			return serve(ctx, listen, connectorService.Hub)
		})
	}
	return runTogether(ctx, loops...)
}
