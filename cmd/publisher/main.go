package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"
	"gorelay/internal/config"
	"gorelay/internal/logger"
	"gorelay/internal/queue"
	"gorelay/internal/repository"
	"gorelay/internal/service"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	config.InitConfig()
	logger.Init()
	defer func() { _ = logger.Log.Sync() }()
	if err := repository.InitDB(); err != nil {
		return fmt.Errorf("initialize MySQL: %w", err)
	}
	sqlDB, err := repository.DB.DB()
	if err != nil {
		return fmt.Errorf("get MySQL pool: %w", err)
	}
	defer sqlDB.Close()
	if err := queue.InitClient(ctx); err != nil {
		return fmt.Errorf("initialize Redis: %w", err)
	}
	defer queue.Close()
	return runPublisherLoop(ctx, config.Get().Publisher, service.PublishPendingTaskOutboxes, logger.Log)
}

// Batches run serially. A failed batch leaves unpublished rows for the next tick.
func runPublisherLoop(
	ctx context.Context,
	cfg config.PublisherConfig,
	publish func(context.Context, int) (int, error),
	log *zap.Logger,
) error {
	return service.RunTaskPublisher(ctx, cfg, publish, log)
}
