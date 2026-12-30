package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	remediationv1 "github.com/carolsimone/continuo/agent-remediation/api/remediation/v1"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/objectstore"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/portbind"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	rcgrpc "github.com/carolsimone/continuo/release-controller/adapters/grpc"
	httpinfra "github.com/carolsimone/continuo/release-controller/adapters/http"
	rcmetrics "github.com/carolsimone/continuo/release-controller/adapters/metrics"
	"github.com/carolsimone/continuo/release-controller/adapters/postgres"
	redisadapter "github.com/carolsimone/continuo/release-controller/adapters/redis"
	s3adapter "github.com/carolsimone/continuo/release-controller/adapters/s3"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	"github.com/carolsimone/continuo/release-controller/config"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
)

// consumerHandlerTimeout bounds each message handler invocation with a context
// deadline, so a genuinely-hung handler eventually returns control to the read
// loop. These handlers do short DB writes and S3 object work, so 60s far
// exceeds any legitimate invocation while still bounding a wedge.
const consumerHandlerTimeout = 60 * time.Second

// topologyCacheSize bounds the decoded topologies release-controller keeps in
// memory. One check is active at a time; the active check, the release it may
// verify, and recent checks still receiving results fit with room to spare.
const topologyCacheSize = 16

// dbPool bounds the Postgres pool when DB_MAX_OPEN_CONNS / DB_MAX_IDLE_CONNS
// are unset: two connections per stream consumer (a handler's transaction and
// a read outside it), plus the outbox relay, background loops and request
// handlers.
var dbPool = pkgconfig.PoolConfig{MaxOpenConns: 15, MaxIdleConns: 5}

func main() {
	// The logger writes at the level LOG_LEVEL names. An unknown level is
	// recorded on v, and the missing-configuration check below stops the
	// component once this logger can report it.
	v := &pkgconfig.Validator{}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: pkgconfig.LoadLogLevel(v)}))

	cfg := config.Load(v)
	if missing := v.Missing(); len(missing) > 0 {
		logger.Error("missing required env vars", "vars", strings.Join(missing, ", "))
		os.Exit(1)
	}

	if cfg.Maintenance {
		logger.Warn("Maintenance mode is on: release intake and remediation retries are refused; the queue activates only the release checks of fixes")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		logger.Info("shutdown signal received")
		cancel()
	}()

	// Health registry feeding /healthz (readiness) and /livez (liveness) —
	// deploy config points the two Kubernetes probes at those DIFFERENT paths
	// (see deploy/continuo/values.yaml). Worker registrations and consumer
	// heartbeats feed both checks (a dead/wedged consumer restarts the pod);
	// dependency probes (Redis/Postgres) feed readiness ONLY (a backing-store
	// outage stops traffic but must not restart a pod whose consumers are
	// already retrying).
	liveReg := liveness.NewRegistry()
	metricsReg := pkgmetrics.New(config.ComponentName)

	// runConsumer starts a tracked stream consumer: a bounded handler deadline
	// so a hung handler eventually returns; RegisterWorker before launch so a
	// missing worker is observable; WorkerExited when Start returns (on a
	// permanent consumer-group bootstrap error as well as on a clean shutdown);
	// and a worker heartbeat probe so a wedged-but-not-exited loop is caught.
	runConsumer := func(name string, consumer *pkgredis.StreamConsumer) {
		consumer.SetComponent(config.ComponentName)
		consumer.SetObserver(metricsReg.Consumers())
		consumer.SetHandlerTimeout(consumerHandlerTimeout)
		liveReg.RegisterWorker(name)
		liveReg.AddWorkerProbe(name+"_heartbeat", 10*time.Second, func(context.Context) error {
			return consumer.Healthy(consumer.HeartbeatBudget())
		})
		go func() {
			err := consumer.Start(ctx)
			liveReg.WorkerExited(name, err)
			if err != nil && ctx.Err() == nil {
				logger.Error("consumer stopped", "consumer", name, "error", err)
			}
		}()
	}

	// The Prometheus listener comes up before any dependency is reachable so a
	// dependency outage stays observable. Serve runs in a plain goroutine; it
	// is stopped when ctx ends.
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
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metricsServer.Shutdown(shutdownCtx)
	}()

	// The HTTP server comes up before any dependency is reachable, with only its
	// health routes, so /livez keeps answering while the boot waits for Postgres
	// and Redis. The startup gate holds /healthz false, keeping the pod out of its
	// Service until the outbox publisher and consumers below are running. The
	// server blocks until ctx is cancelled (graceful 5-second shutdown).
	startup := liveReg.AddStartupGate()
	srv := httpinfra.NewServer(liveReg, cfg.HTTPPort, logger)
	if err := srv.Listen(); err != nil {
		logger.Error("Failed to bind the HTTP port", "port", cfg.HTTPPort, "error", err)
		os.Exit(1)
	}
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		if err := srv.Start(ctx); err != nil {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	// The gRPC port is bound now, before the first outgoing connection, so none
	// of the component's own connections can hold it; it serves once the
	// services below exist.
	grpcListener, err := portbind.Listen(cfg.GRPCPort, "gRPC")
	if err != nil {
		logger.Error("Failed to bind the gRPC port", "port", cfg.GRPCPort, "error", err)
		os.Exit(1)
	}

	db, err := pkgdb.Connect(ctx, cfg.Postgres, dbPool, pkgdb.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for Postgres")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer func() { _ = db.Close() }()
	liveReg.AddProbe("postgres", 5*time.Second, func(ctx context.Context) error {
		return db.PingContext(ctx)
	})
	metricsReg.WatchDB(db.DB, cfg.Postgres.DB)

	// release-controller refuses to run on a database the release migrations
	// have not built. Nothing but the health routes has started yet.
	if err := handlers.CheckReleaseSchemaInitialized(ctx, postgres.NewReleaseSchema(db)); err != nil {
		logger.Error("Refusing to start: the release database is not migrated", "error", err)
		os.Exit(1)
	}

	// One object-storage client, passed to each adapter as the role it uses:
	// prune-time prefix deletion (objectstore.PrefixDeleter), and topology
	// artifact reads and writes (objectstore.ReadWriter).
	objectStore, err := objectstore.New(ctx, objectstore.ConfigFromS3(cfg.S3))
	if err != nil {
		logger.Error("Failed to configure the S3 client", "error", err)
		os.Exit(1)
	}
	candidateSQLDeleter := s3adapter.NewCandidateSQLDeleter(objectStore, logger)

	// Dial agent-remediation once for the RetryRemediation handler, which reads
	// a release's remediation tries before starting another round.
	remediationConn, err := grpc.NewClient(cfg.AgentRemediationGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Error("grpc agent-remediation client dial", "error", err)
		os.Exit(1)
	}
	defer func() { _ = remediationConn.Close() }()
	fixesClient := rcgrpc.NewFixesClient(remediationv1.NewRemediationFixesClient(remediationConn))

	deps := &handlers.Deps{
		NewUoW:    func() uow.UnitOfWork { return postgres.NewUnitOfWork(db, logger, candidateSQLDeleter) },
		Clock:     ports.SystemClock{},
		Telemetry: rcmetrics.NewTelemetry(metricsReg),
		Logger:    logger,
		Bucket:    cfg.S3.Bucket,
		Fixes:     fixesClient,

		Topologies: s3adapter.NewTopologyArtifactStore(objectStore, cfg.S3.Bucket, topologyCacheSize),

		Maintenance:     cfg.Maintenance,
		OntologyEnabled: cfg.OntologyEnabled,

		Rejections:        serialization.ReleaseRejectedJSON{},
		RejectionPayloads: serialization.ReleaseRejectedJSON{},

		Family: cfg.WarehouseFamily,
		Engine: cfg.WarehouseEngine,
	}

	// The API needs only Postgres and S3: a request accepted before Redis answers
	// records its events in the outbox, which the publisher drains once it starts.
	srv.ServeAPI(deps)

	// Redis is a separate workload that may still be starting (or its Service
	// not yet resolvable) when this process boots, so wait for it with backoff
	// instead of exiting on the first refused dial.
	rc, err := pkgredis.Connect(ctx, cfg.Redis, pkgredis.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("shutdown requested while waiting for redis")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("redis connect", "error", err)
		os.Exit(1)
	}
	defer func() { _ = rc.Close() }()
	liveReg.AddProbe("redis", 5*time.Second, func(ctx context.Context) error {
		return rc.Ping(ctx).Err()
	})
	metricsReg.WatchRedis(rc)

	// The outbox relay wakes on the notification a committed insert into its
	// table sends.
	outboxWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.OutboxTable, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("shutdown requested while waiting for the outbox listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for outbox notifications", "error", err)
		os.Exit(1)
	}
	// Closing the listener can wait on a connection attempt in progress, so
	// shutdown stops waiting for it after 5 seconds.
	defer func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelClose()
		_ = outboxWaker.CloseContext(closeCtx)
	}()

	// Start outbox publisher — spawns its own goroutine internally and runs until
	// ctx is cancelled.
	outboxMetrics := pkgoutbox.NewMetrics(metricsReg)
	outboxProc := redisadapter.StartOutboxPublisher(ctx, db, rc, outboxWaker, outboxMetrics, liveReg, logger)
	outboxMetrics.Watch(outboxProc)

	// The queue is advanced once before any consumer runs, so a check left
	// received while no queue event fired starts on this boot: a candidate held
	// while maintenance mode was on activates when the restart that turns it
	// off comes up, not with the next submission. The advance waits out an
	// unreachable Postgres or object store while readiness stays false; any
	// other failure is logged and left to the next queue event, as the
	// consumers do.
	if err := runStartupStep(ctx, logger, "advance the release queue", func(ctx context.Context) error {
		return handlers.AdvanceQueue(ctx, deps)
	}); err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Info("shutdown requested during the startup queue advance")
			os.Exit(0)
		}
		logger.Error("startup queue advance failed; the next queue event retries it", "error", err)
	}

	// Start stream consumers in goroutines; each blocks until ctx is cancelled.
	runConsumer("release_parsed", redisadapter.NewReleaseParsedConsumer(rc, deps, logger))
	runConsumer("validation_result", redisadapter.NewValidationResultConsumer(rc, deps, logger))
	runConsumer("seed_build_completed", redisadapter.NewSeedBuildCompletedConsumer(rc, deps, logger))
	runConsumer("compile_completed", redisadapter.NewCompileCompletedConsumer(rc, deps, logger))
	runConsumer("table_check_completed", redisadapter.NewTableCheckCompletedConsumer(rc, deps, logger))
	runConsumer("max_job_size_told", redisadapter.NewMaxJobSizeToldConsumer(rc, deps, logger))

	// Retention loop: prune terminal releases older than the retention window on
	// the janitor interval. The live release and every release a production pointer names are never pruned.
	retentionDays, err := strconv.Atoi(cfg.RetentionDays)
	if err != nil {
		logger.Error("invalid RELEASE_RETENTION_DAYS", "value", cfg.RetentionDays)
		os.Exit(1)
	}
	janitorEvery, err := time.ParseDuration(cfg.JanitorInterval)
	if err != nil {
		logger.Error("invalid RELEASE_JANITOR_INTERVAL", "value", cfg.JanitorInterval)
		os.Exit(1)
	}
	go func() {
		ticker := time.NewTicker(janitorEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n, err := handlers.PruneFinishedChecks(ctx, deps, retentionDays)
				if err != nil {
					logger.Error("retention prune failed", "error", err)
					continue
				}
				if n > 0 {
					logger.Info("pruned finished release checks", "count", n)
				}
			}
		}
	}()

	// The gRPC server reads and erases through the same database and needs
	// nothing else.
	// Serve runs in a plain goroutine; it is stopped when ctx ends. Serve
	// failing for any other reason exits the process, as the HTTP server's
	// failure does, so the pod restarts instead of staying ready without it.
	grpcServer := rcgrpc.NewServer(grpcListener, deps, logger)
	go func() {
		if err := grpcServer.Start(); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			logger.Error("gRPC server error", "error", err)
			os.Exit(1)
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = grpcServer.Shutdown(shutdownCtx)
	}()

	// Everything is initialised and running: readiness may now turn true.
	startup.Done()

	logger.Info("release-controller started", "http_port", cfg.HTTPPort, "grpc_port", cfg.GRPCPort)

	<-srvDone
}
