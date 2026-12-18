package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	croninfra "github.com/carolsimone/continuo/catalog/adapters/cron"
	grpcinfra "github.com/carolsimone/continuo/catalog/adapters/grpc"
	httpinfra "github.com/carolsimone/continuo/catalog/adapters/http"
	metricsinfra "github.com/carolsimone/continuo/catalog/adapters/metrics"
	neo4jinfra "github.com/carolsimone/continuo/catalog/adapters/neo4j"
	"github.com/carolsimone/continuo/catalog/adapters/redis"
	s3infra "github.com/carolsimone/continuo/catalog/adapters/s3"
	serializationinfra "github.com/carolsimone/continuo/catalog/adapters/serialization"
	"github.com/carolsimone/continuo/catalog/config"
	"github.com/carolsimone/continuo/catalog/service/backup"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure"
	"github.com/carolsimone/continuo/catalog/service/handlers"
	"github.com/carolsimone/continuo/catalog/service/queries"
	"github.com/carolsimone/continuo/catalog/service/uow"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/lifecycle"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/portbind"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	pkgretention "github.com/carolsimone/continuo/pkg/retention"
	"github.com/carolsimone/continuo/pkg/streams"
)

// liveFolderRetry is how long a failed start-up rewrite of the live contracts
// folder waits before it tries again.
const liveFolderRetry = time.Minute

// topologyHandlerTimeout bounds the consumers whose one message covers a whole
// topology or release, which they write to Neo4j in one handler.
const topologyHandlerTimeout = 5 * time.Minute

func main() {
	// The logger writes at the level LOG_LEVEL names. An unknown level is
	// recorded on v, and the missing-configuration check below stops the
	// component once this logger can report it.
	v := &pkgconfig.Validator{}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: pkgconfig.LoadLogLevel(v)}))

	cfg := config.Load(v, croninfra.BackupScheduleParser{})
	if missing := v.Missing(); len(missing) > 0 {
		logger.Error("missing required env vars", "vars", strings.Join(missing, ", "))
		os.Exit(1)
	}

	logger.Info("Starting catalog component")

	// Create context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize lifecycle manager and liveness registry. The lifecycle manager
	// drives the ordered graceful shutdown (stop intake → drain → close infra);
	// the registry tracks background workers and feeds the /ready probe.
	lifecycleManager := lifecycle.NewApplicationLifecycle(logger)
	lifecycleManager.SetupSignalHandlers(cancel, cfg.ShutdownGrace)

	liveReg := liveness.NewRegistry()
	metricsReg := pkgmetrics.New(config.ComponentName)

	// runConsumer starts a tracked stream consumer. Its goroutine is tracked by
	// the lifecycle WaitGroup so shutdown drains in-flight handler invocations
	// before infra is closed. A non-nil return (a genuine exit rather than a
	// clean ctx-cancel stop) flips both readiness and liveness so the unhealthy
	// pod is restarted; a worker heartbeat probe also catches a consumer whose
	// read loop has gone wedged without exiting.
	runConsumer := func(name string, consumer *pkgredis.StreamConsumer) {
		consumer.SetComponent(config.ComponentName)
		consumer.SetObserver(metricsReg.Consumers())
		liveReg.RegisterWorker(name)
		liveReg.AddWorkerProbe(name+"_heartbeat", 10*time.Second, func(context.Context) error {
			return consumer.Healthy(consumer.HeartbeatBudget())
		})
		lifecycleManager.Go(func() {
			err := consumer.Start(ctx)
			liveReg.WorkerExited(name, err)
			if err != nil {
				logger.Error("Consumer exited", "consumer", name, "error", err)
			}
		})
	}

	// ========================================================================
	// INITIALIZE INFRASTRUCTURE
	// ========================================================================

	// The health server comes up before any dependency is reachable so the
	// liveness probe keeps answering while Neo4j or Redis is still starting;
	// otherwise a wait longer than the probe's failure window would restart the
	// pod anyway.
	// Readiness stays false until startup completes (see the startup gate).
	startup := liveReg.AddStartupGate()
	healthServer := httpinfra.NewHealthServer(cfg.HTTPPort, liveReg, logger)
	if err := healthServer.Listen(); err != nil {
		logger.Error("Failed to bind the health port", "port", cfg.HTTPPort, "error", err)
		os.Exit(1)
	}
	go func() {
		if err := healthServer.Start(); err != nil {
			logger.Error("Health server error", "error", err)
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

	// 1. Neo4j client. Neo4j is a separate workload that may still be starting
	// (or its Service not yet resolvable) when this pod boots, so wait for it
	// with backoff instead of exiting and relying on a pod restart.
	neo4jClient, err := neo4jinfra.NewNeo4jClientWithRetry(
		ctx,
		cfg.Neo4j.URI,
		cfg.Neo4j.User,
		cfg.Neo4j.Password,
		logger,
		neo4jinfra.DefaultStartupPolicy(),
	)
	if errors.Is(err, context.Canceled) {
		// A shutdown signal arrived while waiting for Neo4j; nothing was started.
		logger.Info("Shutdown requested while waiting for Neo4j")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to create Neo4j client", "error", err)
		os.Exit(1)
	}
	logger.Info("Neo4j client initialized")

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		logger.Info("Closing Neo4j connection")
		return neo4jClient.Close(ctx)
	})

	// Migrate the graph to the catalog's shape and apply its constraints and
	// indexes before any consumer or gRPC server starts, while readiness is
	// still false, so the first message never meets an unmigrated graph or
	// races a full label scan. Idempotent, resumable after a crash, and fatal
	// on failure.
	if err := neo4jinfra.InitSchema(ctx, neo4jClient, logger); err != nil {
		logger.Error("Failed to initialize Neo4j schema", "error", err)
		os.Exit(1)
	}
	logger.Info("Neo4j schema initialized")

	// 2. Redis client. Redis is a separate workload too: wait for it with
	// backoff rather than exiting on the first refused dial.
	redisClient, err := pkgredis.Connect(ctx, cfg.Redis, pkgredis.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for Redis")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to connect to Redis", "addr", cfg.Redis.Addr(), "error", err)
		os.Exit(1)
	}
	logger.Info("Redis connection established")
	metricsReg.WatchRedis(redisClient)

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		logger.Info("Closing Redis connection")
		return redisClient.Close()
	})

	// Cached dependency probes feed /ready. They run at most once per TTL so the
	// readiness endpoint stays cheap under Kubernetes probe traffic; a failed
	// ping flips readiness until the dependency recovers.
	liveReg.AddProbe("redis", 5*time.Second, func(ctx context.Context) error {
		return redisClient.Ping(ctx).Err()
	})
	liveReg.AddProbe("neo4j", 5*time.Second, neo4jClient.VerifyConnectivity)

	// ========================================================================
	// INITIALIZE REPOSITORIES
	// ========================================================================

	queryRepo := neo4jinfra.NewNodeQueryRepository(neo4jClient, logger)

	// Marker sweeper — keeps the processed-message markers, one node per
	// consumed message, from growing without bound. A marker is kept at least
	// 30 days (the replay horizon), longer when RETENTION_DAYS is longer, so a
	// message the streams can still redeliver always finds its marker. The
	// sweep uses database-clock cutoffs, deletes in batches, and skips a tenant
	// whose backup lease is held. It runs every RETENTION_SWEEP_INTERVAL_MINUTES
	// as a tracked goroutine, so shutdown waits for a sweep in flight.
	markerSweeper := neo4jinfra.NewMarkerSweeper(neo4jClient, logger)
	retentionSweeper := pkgretention.NewSweeper(
		[]pkgretention.Target{
			{
				Name:         "processed_messages",
				Prune:        markerSweeper.Prune,
				AfterSweep:   markerSweeper.AfterSweep,
				MinRetention: model.ReplayHorizon,
			},
		},
		pkgretention.Config{
			Retention: time.Duration(cfg.RetentionDays) * 24 * time.Hour,
			Interval:  time.Duration(cfg.RetentionSweepIntervalMin) * time.Minute,
		},
		logger,
	)
	lifecycleManager.Go(func() { retentionSweeper.Run(ctx) })

	// Contract history sweeper — runs only when CONTRACT_HISTORY_RETENTION_DAYS
	// is above 0; at 0, every contract version is kept. It deletes the
	// promotion edges older than that many days, never a node's two newest, and
	// the versions no edge or pointer then reaches. Like the marker sweep, it
	// skips a tenant whose backup lease is held and runs every
	// RETENTION_SWEEP_INTERVAL_MINUTES as a tracked goroutine.
	if cfg.ContractHistoryRetentionDays > 0 {
		contractHistorySweeper := neo4jinfra.NewContractHistorySweeper(neo4jClient, logger)
		contractHistoryRetention := pkgretention.NewSweeper(
			[]pkgretention.Target{
				{
					Name:       "contract_history",
					Prune:      contractHistorySweeper.Prune,
					AfterSweep: contractHistorySweeper.AfterSweep,
				},
			},
			pkgretention.Config{
				Retention: time.Duration(cfg.ContractHistoryRetentionDays) * 24 * time.Hour,
				Interval:  time.Duration(cfg.RetentionSweepIntervalMin) * time.Minute,
			},
			logger,
		)
		lifecycleManager.Go(func() { contractHistoryRetention.Run(ctx) })
	}

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		return healthServer.Shutdown(ctx)
	})

	// ========================================================================
	// INITIALIZE REDIS CONSUMERS
	// ========================================================================

	// One object-storage client, passed to each adapter as the roles it uses:
	// the topology artifact reader of the topology and versions groups, the
	// code-bundle reader of the versions and failure precedents groups and the
	// contract-bundle reader of the contracts group read objects, and the
	// backup store streams, lists and deletes each tenant's backups.
	objectStore, err := objectstore.New(ctx, objectstore.ConfigFromS3(cfg.S3))
	if err != nil {
		logger.Error("Failed to build the object-storage client", "error", err)
		os.Exit(1)
	}

	// The Neo4j unit of work writes a message's data and its processed-message
	// marker in one transaction. It holds no per-message state, so one
	// instance serves every consumer.
	graphUnitOfWork := neo4jinfra.NewUnitOfWork(neo4jClient, logger)

	// release.promoted:v1 swaps the tenant's live Neo4j topology when
	// release-controller promotes a release, reading the topology from the
	// release's artifact in object storage. The swap decides by promotion seq,
	// so a late or redriven older promotion never reverts the live topology.
	topologyArtifactReader := s3infra.NewTopologyArtifactReader(objectStore)
	releasePromotedHandler := handlers.NewReleasePromotedHandler(graphUnitOfWork, topologyArtifactReader, logger)

	// release.promoted:v1 (versions) — an independent consumer group. It reads
	// the release's code-bundle document and topology artifact from object
	// storage and records the :NodeVersion / :CodeUnitVersion history behind the
	// topology, in batches, through the Neo4j unit of work. Isolated from the
	// swap so promotion never waits on the bundle; it does not wait for the
	// swap either, creating inactive a node the swap has not written yet.
	codeBundleReader := s3infra.NewCodeBundleReader(objectStore)
	releasePromotedVersionsHandler := handlers.NewReleasePromotedVersionsHandler(
		graphUnitOfWork, codeBundleReader, topologyArtifactReader, logger)

	// release.promoted:v1 (contracts) — a third independent consumer group. It
	// reads the release's contract bundle from object storage, verifies it
	// against the promotion's SHA-256, records each node's contract versions,
	// promotion edges and current-contract pointer through the Neo4j unit of
	// work, then rewrites the tenant's live contracts folder
	// (tenants/<tenant>/contracts/live/) under the tenant's live-folder lease,
	// which is not the backup lease, renewing the message's in-flight mark
	// while the rewrite runs. The published files carry the install's warehouse
	// servers entry (cfg.ContractsServer, nil when no host is set) and absolute
	// ontology links under cfg.OntologyBaseURL, as GetNodeDataContract's document
	// does. Isolated
	// from the swap and the code versions so neither waits on the contracts.
	// Its series are registered here whatever the install enables, every label
	// pair at 0.
	contractMetrics := metricsinfra.NewContractMetrics(metricsReg)
	liveFolderLease := neo4jinfra.NewLiveFolderLease(neo4jClient, logger)
	contractReader := neo4jinfra.NewContractQueryRepository(neo4jClient)
	liveFolder := handlers.NewLiveFolder(
		contractReader,
		s3infra.NewLiveContractsStore(objectStore),
		serializationinfra.ODCSYAML{},
		liveFolderLease,
		liveFolderLease,
		contractMetrics,
		cfg.ContractsServer,
		cfg.OntologyBaseURL,
		time.Now,
		logger,
		// A promotion's rewrite names each node's schema as the promotion's own
		// topology artifact declares it, whichever of the swap and the contracts
		// group ran first.
		handlers.WithDeclaredSchemas(topologyArtifactReader),
	)
	releasePromotedContractsHandler := handlers.NewReleasePromotedContractsHandler(
		graphUnitOfWork, s3infra.NewContractBundleReader(objectStore), liveFolder, contractMetrics,
		uow.InFlightTTL/4, logger)

	// A tenant whose live folder was written with other publishing settings
	// has every file rewritten, in a tracked goroutine that neither holds
	// readiness back nor outlives shutdown. A pass that fails is logged, its
	// failed writes counted, and tried again every liveFolderRetry.
	liveFolderTenants := neo4jinfra.NewGraphTenants(neo4jClient)
	lifecycleManager.Go(func() {
		if err := liveFolder.RefreshAtStart(ctx, liveFolderTenants, liveFolderRetry); err != nil {
			logger.Info("Live contracts folder start-up rewrite stopped", "error", err)
		}
	})

	// heal.triggered:v1 (failure precedents) + fix.pr_opened:v1
	// (fixes) + fix.pr_closed:v1 (provenance) — the
	// failure-precedent case base, written under the tenant each message names
	// through the Neo4j unit of work. The failure precedents handler reuses the
	// versions path's bundle reader to fetch the failing code; the fixes
	// and provenance handlers need no bundle. The provenance handler draws the
	// RESOLVED_BY/EDITED case-base edges on a merged PR and stamps every PR's
	// terminal state. The catalog component remains the sole Neo4j writer.
	failurePrecedentsHandler := handlers.NewHealTriggeredFailurePrecedentsHandler(graphUnitOfWork, codeBundleReader, logger)
	fixesHandler := handlers.NewPrOpenedFixesHandler(graphUnitOfWork, logger)
	provenanceHandler := handlers.NewPrClosedProvenanceHandler(graphUnitOfWork, logger)

	// Every catalog consumer is the same shape: a domain handler wrapped
	// by a redis binding, driven by a StreamConsumer on its (stream, group).
	// They are declared in one table and started uniformly via runConsumer;
	// stream/group names always come from pkg/streams constants. timeout is the
	// handler deadline; 0 keeps pkgredis.DefaultHandlerTimeout.
	consumers := []struct {
		name    string
		stream  string
		group   string
		binding pkgredis.MessageHandler
		timeout time.Duration
	}{
		{"release_promoted", streams.ReleasePromotedV1, streams.CatalogReleaseTopology, redis.NewReleasePromotedBinding(releasePromotedHandler, logger), topologyHandlerTimeout},
		{"release_promoted_versions", streams.ReleasePromotedV1, streams.CatalogReleaseVersions, redis.NewReleasePromotedVersionsBinding(releasePromotedVersionsHandler, logger), topologyHandlerTimeout},
		{"release_promoted_contracts", streams.ReleasePromotedV1, streams.CatalogReleaseContracts, redis.NewReleasePromotedContractsBinding(releasePromotedContractsHandler, logger), topologyHandlerTimeout},
		{"heal_triggered_failure_precedents", streams.HealTriggeredV1, streams.CatalogHealTriggeredFailurePrecedents, redis.NewHealTriggeredBinding(failurePrecedentsHandler, logger), 0},
		{"fix_pr_opened_fixes", streams.FixPrOpenedV1, streams.CatalogFixPrOpenedFixes, redis.NewPrOpenedBinding(fixesHandler, logger), 0},
		{"fix_pr_closed_provenance", streams.FixPrClosedV1, streams.CatalogFixPrClosedProvenance, redis.NewPrClosedBinding(provenanceHandler, logger), 0},
	}
	for _, c := range consumers {
		runConsumer(c.name, pkgredis.NewStreamConsumer(redisClient, c.stream, c.group, c.binding, logger,
			pkgredis.WithHandlerTimeout(c.timeout),
			pkgredis.WithInfraClassifier(neo4jinfra.IsUnavailable)))
	}

	// ========================================================================
	// START THE BACKUP
	// ========================================================================

	// With CATALOG_BACKUP_ENABLED, every tenant's graph is backed up at each
	// slot of CATALOG_BACKUP_SCHEDULE (UTC) to
	// tenants/<tenant>/backups/catalog/<UTC time>.jsonl.gz, streamed so memory
	// does not grow with the graph, and the newest CATALOG_BACKUP_KEEP backups
	// of each tenant are kept. A backup holds the tenant's backup lease, so
	// the tenant's writes back off on every pod while it runs. The scheduler
	// is a tracked goroutine: shutdown cancels a backup in flight, which
	// aborts its upload and releases its lease. The backup series are
	// registered only here.
	if cfg.Backup.Enabled {
		backupStore := s3infra.NewBackupStore(objectStore)
		graphTenants := neo4jinfra.NewGraphTenants(neo4jClient)
		taker := backup.NewTaker(
			neo4jinfra.NewBackupLease(neo4jClient, logger),
			neo4jinfra.NewGraphSaver(neo4jClient, config.Version(), logger),
			backupStore,
			metricsinfra.NewBackupMetrics(metricsReg, backup.NewFreshness(graphTenants, backupStore), time.Now, logger),
			cfg.Backup.Keep,
			time.Now,
			logger,
		)
		backupScheduler, err := backup.NewScheduler(cfg.Backup.Schedule, croninfra.BackupScheduleParser{}, graphTenants, taker, time.Now, logger)
		if err != nil {
			logger.Error("Failed to build the catalog backup scheduler", "error", err)
			os.Exit(1)
		}
		lifecycleManager.Go(func() { backupScheduler.Run(ctx) })
		logger.Info("Catalog backup scheduled", "schedule", cfg.Backup.Schedule, "keep", cfg.Backup.Keep)
	} else {
		logger.Info("Catalog backup disabled (CATALOG_BACKUP_ENABLED=false)")
	}

	// ========================================================================
	// START gRPC SERVER
	// ========================================================================

	codeVersionQueryRepo := neo4jinfra.NewCodeVersionQueryRepository(neo4jClient, logger)
	codeVersionQueries := queries.NewCodeVersionQueryService(codeVersionQueryRepo)
	precedentQueryRepo := neo4jinfra.NewPrecedentQueryRepository(neo4jClient, logger)
	precedentQueries := queries.NewPrecedentQueryService(precedentQueryRepo)
	contractQueries := queries.NewContractQueryService(contractReader, serializationinfra.ODCSYAML{}, serializationinfra.CanonicalJSON, cfg.OntologyBaseURL)
	queryHandler := grpcinfra.NewQueryHandler(queryRepo, codeVersionQueries, precedentQueries, contractQueries, logger)
	precedentEraser := failedlogerasure.NewService(neo4jinfra.NewPrecedentFailedLogErasureRepository(neo4jClient, logger), time.Now, logger)
	failedLogErasureHandler := grpcinfra.NewFailedLogErasureHandler(precedentEraser, logger)

	grpcServer := grpcinfra.NewServer(grpcListener, queryHandler, failedLogErasureHandler, logger)

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		return grpcServer.Shutdown(ctx)
	})

	logger.Info("Catalog component initialized, starting gRPC server",
		"grpc_port", cfg.GRPCPort,
		"http_port", cfg.HTTPPort,
	)

	go func() {
		if err := grpcServer.Start(); err != nil {
			logger.Error("gRPC server error", "error", err)
		}
	}()

	// Everything is initialised and serving: readiness (held false by the
	// startup gate since the health server came up) may now turn true.
	startup.Done()

	// Block until the graceful-shutdown sequence has fully completed: stop
	// intake, drain in-flight goroutines, then close infra. No fixed sleep.
	<-lifecycleManager.Done()
	logger.Info("Catalog component stopped")
}
