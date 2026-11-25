package runtimehost

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"
	"gorelay/internal/config"
	"gorelay/internal/connector"
	"gorelay/internal/fetchgov"
	"gorelay/internal/logger"
	"gorelay/internal/luaprocess"
	"gorelay/internal/pipeline"
	"gorelay/internal/repository"
	"gorelay/internal/router"
	"gorm.io/gorm"
)

// Main is shared by the unified executable and the existing command aliases.
func Main(defaultRole string, args []string) {
	if len(args) > 0 && (args[0] == "-child" || args[0] == "--child") {
		luaprocess.Main(args)
		return
	}
	if len(args) == 1 && args[0] == "--browser-egress" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := runBrowserEgress(ctx); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	flags := flag.NewFlagSet("gorelay", flag.ExitOnError)
	role := flags.String("role", defaultRole, "service role: all, app, or worker")
	_ = flags.Parse(args)
	if flags.NArg() != 0 || (*role != "app" && *role != "worker" && *role != "all") {
		fmt.Fprintln(os.Stderr, "usage: gorelay [--role=all|app|worker]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *role); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, role string) error {
	config.InitConfig()
	logger.Init()
	defer logger.Log.Sync()
	if role != "worker" {
		if err := router.ValidateCallerTokens(); err != nil {
			return err
		}
	}

	repository.ExtraMigrator = func(db *gorm.DB) error {
		if err := pipeline.Migrate(db); err != nil {
			return err
		}
		return connector.Migrate(db)
	}
	if err := repository.InitDB(); err != nil {
		return fmt.Errorf("initialize MySQL: %w", err)
	}
	sqlDB, err := repository.DB.DB()
	if err != nil {
		return err
	}
	defer sqlDB.Close()
	defer repository.FlushTaskEvents()

	govCfg, err := fetchgov.ConfigFromEnv()
	if err != nil {
		return fmt.Errorf("load SafeClient config: %w", err)
	}
	client, err := fetchgov.NewSafeClient(govCfg)
	if err != nil {
		return fmt.Errorf("initialize SafeClient: %w", err)
	}
	defer client.Close()

	cfg := connector.ServiceConfig{
		RunnerURL:         strings.TrimSpace(os.Getenv("GORELAY_RUNNER_URL")),
		RunnerToken:       strings.TrimSpace(os.Getenv("GORELAY_RUNNER_TOKEN")),
		CheckpointBaseURL: strings.TrimSpace(os.Getenv("GORELAY_CHECKPOINT_BASE_URL")),
		RespectRobots:     govCfg.RespectRobots,
		SnapshotDir:       strings.TrimSpace(os.Getenv("GORELAY_SNAPSHOT_DIR")),
	}
	if key := strings.TrimSpace(os.Getenv("GORELAY_BRAVE_SEARCH_API_KEY")); key != "" {
		cfg.SearchProvider = connector.NewBraveSearchProvider(key)
	}
	if cfg.RunnerURL == "" {
		cfg.ExecuteLua, err = luaprocess.NewExecutor(client)
		if err != nil {
			return fmt.Errorf("initialize embedded Lua runner: %w", err)
		}
	} else if cfg.RunnerToken == "" {
		return fmt.Errorf("GORELAY_RUNNER_TOKEN is required with GORELAY_RUNNER_URL")
	}
	store := pipeline.NewStore(repository.DB, cfg.SnapshotDir)
	if endpoint := strings.TrimSpace(os.Getenv("GORELAY_MINIO_ENDPOINT")); endpoint != "" {
		blobCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		store.CaptureBlobs, err = pipeline.NewMinIOBlobStore(blobCtx, endpoint,
			strings.TrimSpace(os.Getenv("GORELAY_MINIO_BUCKET")), os.Getenv("GORELAY_MINIO_ACCESS_KEY"), os.Getenv("GORELAY_MINIO_SECRET_KEY"))
		cancel()
		if err != nil {
			return fmt.Errorf("initialize MinIO blob store: %w", err)
		}
	}
	defer store.WaitSnapshots()
	conn, err := connector.NewService(repository.DB, client, store, cfg)
	if err != nil {
		return fmt.Errorf("initialize connector service: %w", err)
	}
	defer conn.WaitTelemetry()

	appCfg := config.Get()
	if appCfg.App.PprofPort > 0 {
		diagCtx, disable := context.WithCancel(ctx)
		defer disable()
		go func() {
			addr := fmt.Sprintf("127.0.0.1:%d", appCfg.App.PprofPort)
			if err := serve(diagCtx, addr, http.DefaultServeMux); err != nil {
				logger.Log.Warn("pprof stopped", zap.Error(err))
			}
		}()
	}
	var roles []func(context.Context) error
	if role != "worker" {
		roles = append(roles, func(ctx context.Context) error {
			if strings.EqualFold(os.Getenv("GORELAY_CANARY_ENABLED"), "true") {
				conn.StartHotCanaryMonitor(ctx, 15*time.Minute, 14*24*time.Hour, 6*time.Hour)
			}
			return serve(ctx, fmt.Sprintf(":%d", appCfg.App.Port), router.SetupRouter(conn))
		})
	}
	if role != "app" {
		roles = append(roles, func(ctx context.Context) error {
			return runWorker(ctx, appCfg, conn, store)
		})
	}
	logger.Log.Info("GoRelay starting", zap.String("role", role), zap.Bool("embedded_lua", cfg.ExecuteLua != nil))
	return runTogether(ctx, roles...)
}

func runTogether(ctx context.Context, loops ...func(context.Context) error) error {
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, len(loops))
	for _, loop := range loops {
		go func() { done <- loop(child) }()
	}
	var first error
	for range loops {
		err := <-done
		if first == nil && err != nil && !errors.Is(err, context.Canceled) {
			first = err
		}
		cancel()
	}
	return first
}

func serve(ctx context.Context, addr string, handler http.Handler) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := server.Shutdown(shutdown)
		if err != nil {
			_ = server.Close()
		}
		<-done
		return err
	}
	return nil
}
