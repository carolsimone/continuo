package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"time"

	"github.com/carolsimone/continuo/agent-chat/adapters/cliexec"
	"github.com/carolsimone/continuo/agent-chat/adapters/grpcserver"
	agenthttp "github.com/carolsimone/continuo/agent-chat/adapters/http"
	"github.com/carolsimone/continuo/agent-chat/adapters/llmprovider"
	chatmetrics "github.com/carolsimone/continuo/agent-chat/adapters/metrics"
	"github.com/carolsimone/continuo/agent-chat/adapters/postgres"
	"github.com/carolsimone/continuo/agent-chat/adapters/ratelimit"
	"github.com/carolsimone/continuo/agent-chat/adapters/s3"
	"github.com/carolsimone/continuo/agent-chat/config"
	agentchatv1 "github.com/carolsimone/continuo/agent-chat/proto/agentchat/v1"
	"github.com/carolsimone/continuo/agent-chat/service/chat"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/carolsimone/continuo/agent-chat/service/retention"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/lifecycle"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/portbind"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// dbPool bounds the Postgres pool when DB_MAX_OPEN_CONNS / DB_MAX_IDLE_CONNS
// are unset: the gRPC sessions' queries.
var dbPool = pkgconfig.PoolConfig{MaxOpenConns: 20, MaxIdleConns: 5}

// metricsComponentName labels agent-chat's metrics. It is deliberately not
// config.ComponentName: that constant marks the components that run stream
// consumers and produce dead letters, which agent-chat does not.
const metricsComponentName = "agent-chat"

func main() {
	// The logger writes at the level LOG_LEVEL names. An unknown level is
	// recorded on v, and the missing-configuration check below stops the
	// component once this logger can report it.
	v := &pkgconfig.Validator{}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: pkgconfig.LoadLogLevel(v)}))

	cfg := config.Load(v)
	if missing := v.Missing(); len(missing) > 0 {
		logger.Error("missing required configuration", "vars", strings.Join(missing, ", "))
		os.Exit(1)
	}

	if cfg.LLMAPIKey == "" {
		logger.Warn("LLM_API_KEY is not set; agent-chat will start and serve gRPC, but chat sessions will fail until a key is supplied")
	}

	logger.Info("Starting agent-chat component")

	// Create root context cancelled by shutdown signal.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize lifecycle manager and liveness registry. The lifecycle manager
	// drives the ordered graceful shutdown (stop intake → drain → close infra);
	// the registry tracks dependency probes and feeds the /ready probe.
	lifecycleManager := lifecycle.NewApplicationLifecycle(logger)
	lifecycleManager.SetupSignalHandlers(cancel, cfg.ShutdownGrace)

	liveReg := liveness.NewRegistry()
	metricsReg := pkgmetrics.New(metricsComponentName)

	// HTTP health server: /health is a plain process-up probe. /ready is backed
	// by the liveness registry so traffic stops when Postgres is unreachable;
	// /livez is the liveness probe and has no workers or heartbeats registered
	// here, so it stays 200. It comes up before any dependency is reachable so
	// /livez keeps answering while the boot waits for Redis; the startup gate
	// holds /ready false until the gRPC server is serving.
	startup := liveReg.AddStartupGate()
	healthServer := agenthttp.NewServer(cfg.HealthPort, liveReg, logger)
	if err := healthServer.Listen(); err != nil {
		logger.Error("Failed to bind the health port", "port", cfg.HealthPort, "error", err)
		os.Exit(1)
	}
	go func() {
		if err := healthServer.Start(); err != nil {
			logger.Error("health server error", "error", err)
		}
	}()

	// The Prometheus listener comes up with the health server so a dependency
	// outage stays observable. Serve runs in a plain goroutine; the lifecycle
	// manager stops it at shutdown.
	metricsServer, err := pkgmetrics.Listen(cfg.MetricsPort, metricsReg, logger)
	if err != nil {
		logger.Error("Failed to bind the metrics port", "port", cfg.MetricsPort, "error", err)
		os.Exit(1)
	}
	go func() {
		if err := metricsServer.Serve(); err != nil {
			logger.Error("Metrics server error", "error", err)
		}
	}()
	lifecycleManager.RegisterShutdownHandler(metricsServer.Shutdown)

	// The gRPC port is bound now, before the first outgoing connection, so none
	// of the component's own connections can hold it; it serves once the
	// services below exist.
	grpcListener, err := portbind.Listen(cfg.GRPCPort, "gRPC")
	if err != nil {
		logger.Error("Failed to bind the gRPC port", "port", cfg.GRPCPort, "error", err)
		os.Exit(1)
	}

	// Postgres connection.
	db, err := pkgdb.Connect(ctx, cfg.Postgres, dbPool, pkgdb.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for Postgres")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	logger.Info("postgres connection established")
	metricsReg.WatchDB(db.DB, cfg.Postgres.DB)

	// Register database cleanup (LIFO — runs after gRPC and health servers close).
	lifecycleManager.RegisterShutdownHandler(func(_ context.Context) error {
		logger.Info("Closing database connection")
		return db.Close()
	})

	// Postgres readiness probe: reports NOT ready when Postgres is unreachable.
	liveReg.AddProbe("postgres", 5*time.Second, func(ctx context.Context) error {
		return db.PingContext(ctx)
	})

	// CLI catalog: runs `continuo describe` to discover available tools.
	catalog, err := cliexec.LoadCatalog(ctx, cfg.CLIPath)
	if err != nil {
		logger.Error("failed to load CLI catalog", "cli_path", cfg.CLIPath, "error", err)
		os.Exit(1)
	}
	logger.Info("CLI catalog loaded", "tools", len(catalog.Tools()))

	// os.Environ() returns a fresh copy of the environment slice, so the append
	// below is safe and does not alias the process environment. The initiating
	// identity is not baked in here: Execute stamps CONTINUO_ACTOR per call from
	// the authenticated chat operator, so each action is attributed to the human
	// who approved it (empty → run-controller's system sentinel).
	cliEnv := append(
		os.Environ(),
		"CONTINUO_RUN_CONTROLLER_ADDR="+cfg.RunControllerAddr,
		"CONTINUO_CATALOG_ADDR="+cfg.CatalogAddr,
	)
	// An unset dead-letter or release-controller address is not forwarded, so
	// the CLI falls back to its own default rather than receiving a blank
	// override.
	if cfg.DeadLetterAddr != "" {
		cliEnv = append(cliEnv, "CONTINUO_DEAD_LETTER_ADDR="+cfg.DeadLetterAddr)
	}
	if cfg.ReleaseAddr != "" {
		cliEnv = append(cliEnv, "CONTINUO_RELEASE_CONTROLLER_ADDR="+cfg.ReleaseAddr)
	}
	executor := cliexec.NewExecutor(catalog, cfg.CLIPath, cliEnv, cfg.ToolTimeout, cfg.ToolResultMaxBytes, logger)

	// LLM provider. LLM_BASE_URL, when set, is the root every provider's
	// requests go to; the client sends them through HTTP_PROXY / HTTPS_PROXY
	// except to the hosts NO_PROXY lists.
	provider, err := llmprovider.New(cfg.LLMProvider, cfg.LLMAPIKey, cfg.LLMModel, cfg.LLMBaseURL, llmprovider.NewHTTPClient())
	if err != nil {
		logger.Error("unsupported LLM provider", "provider", cfg.LLMProvider, "error", err)
		os.Exit(1)
	}

	repo := postgres.NewThreadRepository(db)

	// Rate limiter. With more than one replica the per-user limit must be
	// enforced from a shared store, otherwise it degrades to per-replica. When
	// REDIS_ADDR is set we use the Redis-backed limiter (global across
	// replicas); otherwise the process-local in-memory limiter (single replica).
	var limiter ports.RateLimiter
	if cfg.RedisEnabled {
		// Redis is a separate workload that may still be starting (or its
		// Service not yet resolvable) when this process boots, so wait for it
		// with backoff instead of exiting on the first refused dial.
		redisClient, err := pkgredis.Connect(ctx, cfg.Redis, pkgredis.DefaultStartupPolicy(), logger)
		if errors.Is(err, context.Canceled) {
			logger.Info("Shutdown requested while waiting for Redis")
			os.Exit(0)
		}
		if err != nil {
			logger.Error("failed to connect to Redis for rate limiting", "addr", cfg.Redis.Addr(), "error", err)
			os.Exit(1)
		}
		logger.Info("Redis connection established for shared rate limiting", "addr", cfg.Redis.Addr())
		metricsReg.WatchRedis(redisClient)
		lifecycleManager.RegisterShutdownHandler(func(_ context.Context) error {
			logger.Info("Closing Redis connection")
			return redisClient.Close()
		})
		limiter = ratelimit.NewRedis(redisClient, cfg.RateLimitPerMinute)
	} else {
		logger.Info("REDIS_ADDR unset; using in-memory rate limiter (single replica)")
		limiter = ratelimit.NewMemory(cfg.RateLimitPerMinute)
	}

	// Optional S3 archiver for thread retention, writing through the shared
	// object-storage client as its objectstore.Writer role. Static S3 keys
	// when both are set; otherwise the SDK's default credential chain (IAM
	// role, workload identity).
	var archiver ports.Archiver
	if cfg.RetentionArchiveS3 {
		sv := &pkgconfig.Validator{}
		s3cfg := pkgconfig.LoadS3(sv)
		if missing := sv.Missing(); len(missing) > 0 {
			logger.Error("S3 archive enabled but configuration missing", "vars", strings.Join(missing, ", "))
			os.Exit(1)
		}
		objectStore, err := objectstore.New(ctx, objectstore.ConfigFromS3(s3cfg))
		if err != nil {
			logger.Error("Failed to build the object-storage client", "error", err)
			os.Exit(1)
		}
		archiver = s3.NewArchiver(objectStore)
	}

	// Retention job sweeps idle threads on a configurable interval. It stops
	// when the root context is cancelled.
	go retention.NewJob(repo, archiver, cfg.RetentionDays, logger).Run(ctx, cfg.RetentionSweepEvery)

	deps := chat.Deps{
		Provider: provider,
		Catalog:  catalog,
		Executor: executor,
		Repo:     repo,
		Limiter:  limiter,
		Metrics:  chatmetrics.NewChatMetrics(metricsReg),
		Logger:   logger,
		Cfg: chat.Config{
			SystemPrompt:  cfg.SystemPrompt,
			MaxIterations: cfg.MaxIterations,
			MaxTurnTokens: cfg.MaxTurnTokens,
			WindowTokens:  cfg.WindowTokens,
			ConfirmTTL:    cfg.ConfirmTTL,
			CLIName:       "continuo",
		},
	}

	// Stream panic-recovery interceptor: a panic inside a streaming session
	// handler must not crash the process. It logs the stack, then returns
	// codes.Internal to the client so the stream is cleanly terminated.
	streamRecovery := func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("panic in gRPC stream handler", "panic", fmt.Sprintf("%v", r), "stack", string(debug.Stack()))
				err = status.Errorf(codes.Internal, "internal server error")
			}
		}()
		return handler(srv, ss)
	}

	// gRPC server with the stream panic-recovery interceptor.
	grpcSrv := grpc.NewServer(grpc.StreamInterceptor(streamRecovery))
	agentchatv1.RegisterAgentChatServer(grpcSrv, grpcserver.NewServer(deps, logger, cfg.MaxConcurrentSessions))

	// Register gRPC server shutdown (LIFO order: gRPC first, then health, then DB).
	lifecycleManager.RegisterShutdownHandler(func(_ context.Context) error {
		logger.Info("initiating graceful gRPC shutdown")
		shutdownDone := make(chan struct{})
		go func() {
			grpcSrv.GracefulStop()
			close(shutdownDone)
		}()
		select {
		case <-shutdownDone:
		case <-time.After(cfg.ShutdownGrace):
			logger.Warn("gRPC shutdown grace period exceeded; forcing stop")
			grpcSrv.Stop()
		}
		return nil
	})

	// Start gRPC server in a goroutine; errors are logged but the process lets
	// the lifecycle manager drive the exit.
	go func() {
		if err := grpcSrv.Serve(grpcListener); err != nil {
			logger.Error("gRPC server error", "error", err)
		}
	}()

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		return healthServer.Shutdown(ctx)
	})

	// Everything is initialised and serving: readiness may now turn true.
	startup.Done()

	logger.Info("agent-chat started",
		"grpc_port", cfg.GRPCPort,
		"health_port", cfg.HealthPort,
		"llm_provider", cfg.LLMProvider,
		"llm_base_url", cfg.LLMBaseURL,
		"llm_model", cfg.LLMModel,
	)

	// Block until the graceful-shutdown sequence has fully completed. The signal
	// handler cancels ctx (stops intake), drains in-flight goroutines, then runs
	// the infra-close handlers; Done() closes only after that sequence finishes.
	<-lifecycleManager.Done()
	logger.Info("agent-chat stopped")
}
