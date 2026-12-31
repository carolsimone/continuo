package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/adapters/http"
	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	ecmetrics "github.com/carolsimone/continuo/execution-controller/adapters/metrics"
	"github.com/carolsimone/continuo/execution-controller/adapters/pki"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/publisher"
	"github.com/carolsimone/continuo/execution-controller/adapters/recipes"
	"github.com/carolsimone/continuo/execution-controller/adapters/redis"
	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/config"
	ecmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	domainworkerconn "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/dependentsdrop"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/service/outcomes"
	"github.com/carolsimone/continuo/execution-controller/service/quotas"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerfiles"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/lifecycle"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmessageprocessing "github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/portbind"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	pkgretention "github.com/carolsimone/continuo/pkg/retention"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// consumerHandlerTimeout bounds each message handler invocation, so a hung
// handler eventually returns control to the read loop. Handlers do short DB
// writes, and none waits for a Job; 60s far exceeds any legitimate
// invocation.
const consumerHandlerTimeout = 60 * time.Second

// cancelledRunsSweepInterval is how often the fences of runs cancelled longer
// ago than the replay horizon are deleted.
const cancelledRunsSweepInterval = time.Hour

// offlineStopsInterval is how often the attempts asked to stop whose worker
// stays offline are looked at, to settle each once no pod of it can run.
const offlineStopsInterval = 30 * time.Second

// earlierAttemptsInterval is how often the started attempts no worker holds,
// which an execution-controller of an earlier version started itself, are
// claimed from their tenant's worker.
const earlierAttemptsInterval = 30 * time.Second

// workerCertificateLifetime is how long a worker certificate execution-controller
// signs stays valid. A worker registers again, before it connects, once a
// third or less of its certificate's validity is left; a connection already
// open stays open past the certificate's expiry.
const workerCertificateLifetime = 24 * time.Hour

// The live buffer keeps the latest 2 MiB of a running attempt's printed
// output, for an hour after the attempt's last piece. The attempt's live
// numbers stay for an hour after the last ones.
const (
	liveOutputMaxBytes = 2 << 20
	liveOutputTTL      = time.Hour
)

// dbPool bounds the Postgres pool when DB_MAX_OPEN_CONNS / DB_MAX_IDLE_CONNS
// are unset: two connections per stream consumer (a handler's transaction and
// a read outside it), plus the outbox relay, background loops and request
// handlers.
var dbPool = pkgconfig.PoolConfig{MaxOpenConns: 30, MaxIdleConns: 5}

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
	logger.Info("Starting execution-controller component")

	// The worker port's certificate authority, certificate and standing
	// registration token. An install that cannot show them takes no worker,
	// so a missing or broken file stops the component here.
	workerPort, err := pki.LoadWorkerPort(cfg.WorkerPKIDir, events.DefaultTenantID)
	if err != nil {
		logger.Error("Refusing to start: the worker PKI cannot be read", "dir", cfg.WorkerPKIDir, "error", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lifecycleManager := lifecycle.NewApplicationLifecycle(logger)
	lifecycleManager.SetupSignalHandlers(cancel, cfg.ShutdownGrace)

	// /ready = workers + heartbeats + dependency probes; /livez = workers +
	// heartbeats only, so a backing-store outage stops traffic without
	// restarting a pod whose consumers are already retrying.
	liveReg := liveness.NewRegistry()
	metricsReg := pkgmetrics.New(config.ComponentName)

	startConsumer := func(name string, consumer *pkgredis.StreamConsumer, handlerTimeout time.Duration) {
		consumer.SetComponent(config.ComponentName)
		consumer.SetObserver(metricsReg.Consumers())
		consumer.SetHandlerTimeout(handlerTimeout)
		liveReg.RegisterWorker(name)
		liveReg.AddWorkerProbe(name+"_heartbeat", 10*time.Second, func(context.Context) error {
			return consumer.Healthy(consumer.HeartbeatBudget())
		})
		lifecycleManager.Go(func() {
			err := consumer.Start(ctx)
			liveReg.WorkerExited(name, err)
			if err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("Consumer exited", "consumer", name, "error", err)
			}
		})
	}
	runConsumer := func(name string, consumer *pkgredis.StreamConsumer) {
		startConsumer(name, consumer, consumerHandlerTimeout)
	}
	// runWorker runs a background loop as a tracked goroutine registered with
	// the liveness registry; a clean shutdown is not an error.
	runWorker := func(name string, run func(context.Context) error) {
		liveReg.RegisterWorker(name)
		lifecycleManager.Go(func() {
			err := run(ctx)
			if errors.Is(err, context.Canceled) {
				err = nil
			}
			liveReg.WorkerExited(name, err)
			if err != nil {
				logger.Error("Worker exited", "worker", name, "error", err)
			}
		})
	}

	// The health server comes up before any dependency is reachable so /livez
	// keeps answering while the boot waits for Redis; the startup gate holds
	// /ready false until every consumer below is running.
	startup := liveReg.AddStartupGate()
	healthServer := http.NewHealthServer(cfg.HTTPPort, liveReg, logger)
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

	// The worker port and the internal port are bound now, before the first
	// outgoing connection, so none of the component's own connections can hold
	// them; each serves once its services below exist.
	workerListener, err := portbind.Listen(cfg.WorkerGRPCPort, "worker")
	if err != nil {
		logger.Error("Failed to bind the worker port", "port", cfg.WorkerGRPCPort, "error", err)
		os.Exit(1)
	}
	internalListener, err := portbind.Listen(cfg.InternalGRPCPort, "internal")
	if err != nil {
		logger.Error("Failed to bind the internal port", "port", cfg.InternalGRPCPort, "error", err)
		os.Exit(1)
	}

	// ---- infrastructure ----

	pgDB, err := pkgdb.Connect(ctx, cfg.Postgres, dbPool, pkgdb.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for Postgres")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		logger.Info("Closing PostgreSQL connection")
		return pgDB.Close()
	})
	liveReg.AddProbe("postgres", 5*time.Second, func(ctx context.Context) error { return pgDB.PingContext(ctx) })
	metricsReg.WatchDB(pgDB.DB, cfg.Postgres.DB)

	// execution-controller reads columns an execution database not yet
	// migrated lacks, so it refuses to start until the migration has applied;
	// the pod restarts until it has. Nothing else has started yet.
	if err := handlers.CheckSchema(ctx, postgres.NewSchemaColumns(pgDB)); err != nil {
		logger.Error("Refusing to start: the execution database is not migrated", "error", err)
		os.Exit(1)
	}

	// Redis is a separate workload that may still be starting (or its Service
	// not yet resolvable) when this process boots, so wait for it with backoff
	// instead of exiting on the first refused dial.
	redisClient, err := pkgredis.Connect(ctx, cfg.Redis, pkgredis.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for Redis")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to connect to Redis", "addr", cfg.Redis.Addr(), "error", err)
		os.Exit(1)
	}
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		logger.Info("Closing Redis connection")
		return redisClient.Close()
	})
	liveReg.AddProbe("redis", 5*time.Second, func(ctx context.Context) error { return redisClient.Ping(ctx).Err() })
	metricsReg.WatchRedis(redisClient)

	// dbt command dialect, resolved per project at Job-build time. A missing
	// file means built-in plain-dbt commands; an invalid file is fatal.
	cmdResolver, err := commandcfg.Load(os.Getenv("DBT_COMMANDS_CONFIG_PATH"), logger)
	if err != nil {
		logger.Error("Invalid dbt commands config", "error", err)
		os.Exit(1)
	}
	// The recipe of every Job the worker runs: a Job waits for a machine up to
	// the machine timeout; on it, a task's attempt runs up to the start timeout
	// plus the task's own timeout, a release leg's up to the start timeout plus
	// the install's task timeout.
	recipeBuilder := recipes.New(cmdResolver, recipes.Timeouts{Machine: cfg.JobMachineTimeout, Start: cfg.JobStartTimeout, Leg: cfg.TaskTimeout}, cfg.WarehouseEngine)

	// The schema Jobs that create and drop a release check's candidate schema,
	// and the dependents drop after a late-binding seed load, are tries the worker runs: each is
	// handed to the tenant's worker in the transaction that decides it, and
	// execution-controller never connects to the warehouse.
	workerJobs := workerjobs.New(workerjobs.Deps{Recipes: recipeBuilder, Logger: logger})

	// The object-storage client: static S3 keys when both are set; otherwise
	// the SDK's default credential chain (IAM role, workload identity). Every
	// read and write goes through the sealed store over it, so a file in a
	// tenant's sealed folder is sealed with a key derived from the install
	// key, and every other object is kept as it is.
	objectStore, err := objectstore.New(ctx, objectstore.ConfigFromS3(cfg.S3))
	if err != nil {
		logger.Error("Failed to build the object-storage client", "error", err)
		os.Exit(1)
	}
	objectKeys, err := sealed.NewKeys(cfg.ObjectEncryptionKey)
	if err != nil {
		logger.Error("Failed to read the install key of the tenants' files", "error", err)
		os.Exit(1)
	}
	tenantFiles := sealed.NewStore(objectStore, objectKeys)
	logUploader := s3adapter.NewLogUploader(tenantFiles)

	cancelledRunsRepo := postgres.NewCancelledRunsRepository(pgDB)

	// A fresh unit of work per inbound message keeps concurrent handlers isolated.
	uowFactory := func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(pgDB, logger) }

	// The attempts reported stopped because their run was cancelled.
	stopMetrics := ecmetrics.NewStops(metricsReg)

	// ---- handlers and bindings ----

	taskDispatchHandler := handlers.NewTaskDispatchHandler(cmdResolver, stopMetrics, cfg.SeedLoadMacro, logger,
		handlers.WithIntentNotifier(postgres.NewIntentNotifier(pgDB)))
	runCancelledHandler := handlers.NewRunCancelledHandler(stopMetrics, logger, postgres.NewIntentNotifier(pgDB))
	validationReqHandler := handlers.NewValidationRequestedHandler(logger, workerJobs)
	seedBuildReqHandler := handlers.NewSeedBuildRequestedHandler(logger, workerJobs)
	schemaDrop := redis.NewSchemaDrop(uowFactory, handlers.NewSchemaTeardownHandler(workerJobs,
		s3adapter.NewSeedCheckFiles(tenantFiles)))
	compileReqHandler := handlers.NewCompileRequestedHandler(logger)
	tableCheckReqHandler := handlers.NewTableCheckRequestedHandler(logger)

	newConsumer := func(stream, group string, binding pkgredis.MessageHandler) *pkgredis.StreamConsumer {
		c := pkgredis.NewStreamConsumer(redisClient, stream, group, binding, logger)
		logger.Info("consumer initialized", "stream", stream, "group", group)
		return c
	}

	taskDispatchConsumer := newConsumer(streams.TaskDispatchV1, streams.ExecutionControllerTaskDispatch,
		redis.NewTaskDispatchBinding(uowFactory, taskDispatchHandler, logger))
	runCancelledConsumer := newConsumer(streams.RunCancelledV1, streams.ExecutionControllerRunCancelled,
		redis.NewRunCancelledBinding(uowFactory, runCancelledHandler, logger))
	validationReqConsumer := newConsumer(streams.ValidationRequestedV1, streams.ExecutionControllerValidationRequested,
		redis.NewValidationRequestedBinding(uowFactory, validationReqHandler, logger))
	seedBuildReqConsumer := newConsumer(streams.SeedBuildRequestedV1, streams.ExecutionControllerSeedBuildRequested,
		redis.NewSeedBuildRequestedBinding(uowFactory, seedBuildReqHandler, logger))
	tableCheckReqConsumer := newConsumer(streams.TableCheckRequestedV1, streams.ExecutionControllerTableCheckRequested,
		redis.NewTableCheckRequestedBinding(uowFactory, tableCheckReqHandler, logger))
	compileReqConsumer := newConsumer(streams.CompileRequestedV1, streams.ExecutionControllerCompileRequested,
		redis.NewCompileRequestedBinding(uowFactory, compileReqHandler, logger))
	validationResultTeardownConsumer := newConsumer(streams.ValidationResultV1, streams.ExecutionControllerValidationResultTeardown,
		redis.NewValidationResultTeardownBinding(schemaDrop, logger))
	releaseCheckFinishedTeardownConsumer := newConsumer(streams.ReleaseCheckFinishedV1, streams.ExecutionControllerReleaseCheckFinished,
		redis.NewReleaseCheckFinishedTeardownBinding(schemaDrop, logger))
	releasePromotedTeardownConsumer := newConsumer(streams.ReleasePromotedV1, streams.ExecutionControllerReleasePromoted,
		redis.NewReleasePromotedTeardownBinding(schemaDrop, logger))
	releaseRejectedTeardownConsumer := newConsumer(streams.ReleaseRejectedV1, streams.ExecutionControllerReleaseRejected,
		redis.NewReleaseRejectedTeardownBinding(schemaDrop, logger))

	// ---- background workers ----

	// Task status reports and release-leg results flow through this
	// outbox; the relay wakes on the notification a committed insert sends, so
	// a result reaches its stream without waiting for a poll.
	outboxWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.OutboxTable, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for the outbox listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for outbox notifications", "error", err)
		os.Exit(1)
	}
	// Closing the listener can wait on a connection attempt in progress, so
	// the handler stops waiting at the shutdown deadline.
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return outboxWaker.CloseContext(ctx) })
	outboxMetrics := pkgoutbox.NewMetrics(metricsReg)
	outboxProcessor := pkgoutbox.NewProcessor(pgDB, postgres.OutboxTable, publisher.NewOutboxPublisher(redisClient, logger), nil, logger,
		pkgoutbox.ProcessorConfig{Tick: pkgoutbox.FallbackTick, BatchSize: 100, Waker: outboxWaker, Observer: outboxMetrics})
	outboxMetrics.Watch(outboxProcessor)
	runWorker("outbox_processor", outboxProcessor.Run)

	// The dispatcher wakes on the notification the deployments table's
	// triggers send when a deployment is accepted or Job capacity is released, so
	// queued work starts without waiting for the 5 s poll.
	dispatcherWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.DeploymentsChannel, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for the dispatcher listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for deployment notifications", "error", err)
		os.Exit(1)
	}
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return dispatcherWaker.CloseContext(ctx) })

	newDeploymentRepo := func(exec pkgoutbox.Executor) repository.DeploymentRepository {
		return postgres.NewDeploymentsRepository(exec, logger)
	}
	newAdmissionRepo := func(exec pkgoutbox.Executor) repository.AdmissionRepository {
		return postgres.NewAdmissionRepository(exec, logger)
	}
	deployDispatcher := deployer.NewDispatcher(
		pgDB,
		newDeploymentRepo,
		func(exec pkgoutbox.Executor) repository.ValidationAggregateRepository {
			return postgres.NewValidationAggregateRepository(exec)
		},
		newAdmissionRepo,
		func(exec pkgoutbox.Executor) repository.CancelledRunsRepository {
			return postgres.NewCancelledRunsRepository(exec)
		},
		cfg.MaxConcurrentJobs, logger,
		deployer.DispatcherConfig{Tick: 5 * time.Second, BatchSize: 50, Waker: dispatcherWaker,
			ErrorMessageMaxLen: cfg.ErrorMessageMaxLength, StopMetrics: stopMetrics,
			// Each tenant holds at most its Job share, or the Job capacity its
			// worker offers when smaller; MaxConcurrentJobs bounds them all.
			TenantJobShares: cfg.TenantJobShares,
			// Every Job goes to the tenant's worker: the launch writes its
			// recipe into a Run intent and notifies every instance once it
			// commits. The worker may create the Job until the start timeout
			// has passed.
			Worker: &deployer.WorkerPath{
				Recipes: recipeBuilder,
				NewIntents: func(exec pkgoutbox.Executor) repository.WorkerIntentRepository {
					return postgres.NewWorkerIntentRepository(exec)
				},
				Notifier:     postgres.NewIntentNotifier(pgDB),
				StartTimeout: cfg.JobStartTimeout,
				Jobs:         workerJobs,
			}},
	)

	runWorker("deploy_dispatcher", deployDispatcher.Run)

	// A release check leg's node outcome settles its leg, from the worker's
	// exit record.
	legOutcomes := outcomes.NewRecorder(logger)

	// Every minute, return to the queue the reservations a crashed launcher
	// left behind.
	admissionReconciler := deployer.NewReconciler(pgDB, newAdmissionRepo, logger, deployer.ReconcilerConfig{})
	runWorker("admission_reconciler", admissionReconciler.Run)

	// Every hour, the fences of runs cancelled longer ago than the replay
	// horizon are deleted: no message of such a run is replayed any more.
	runWorker("cancelled_runs_sweeper", func(ctx context.Context) error {
		ticker := time.NewTicker(cancelledRunsSweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if n, err := cancelledRunsRepo.DeleteOlderThan(ctx, model.ReplayHorizon); err != nil {
					logger.Error("cancelled_runs sweep failed", "error", err)
				} else if n > 0 {
					logger.Info("Swept expired cancelled_runs rows", "count", n)
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})

	// Retention sweeper — keeps the two unbounded-growth tables in check:
	// processed execution_outbox rows and message_processing dedup rows (the
	// latter retains a full payload per consumed message). Processed outbox rows
	// are kept RETENTION_DAYS; dedup rows, whatever their state, are kept at
	// least 30 days (the replay horizon), longer when RETENTION_DAYS is longer. A
	// dedup row an outbox row still references is kept until that outbox row is
	// pruned. Both are pruned on the same timer using DB-clock cutoffs.
	mpPruner := pkgmessageprocessing.NewPruner(pgDB, postgres.OutboxTable, logger)
	retentionSweeper := pkgretention.NewSweeper(
		[]pkgretention.Target{
			pkgoutbox.OutboxRetentionTarget(pgDB, postgres.OutboxTable, logger),
			{
				Name:         "message_processing",
				Prune:        mpPruner.DeleteOlderThan,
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

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return healthServer.Shutdown(ctx) })

	// ---- worker port ----

	// Workers register and hold their connections here. This instance holds
	// the lease of every worker whose connection it took, renews them all in
	// one statement each heartbeat interval, and releases each when its
	// connection closes. The instance is named by its host name: its pod's in
	// Kubernetes, its container's in compose.
	instance, err := os.Hostname()
	if err != nil {
		logger.Error("Failed to read the host name that names this instance", "error", err)
		os.Exit(1)
	}
	// A worker removed by a row in worker_removals is cut off within moments:
	// the insert's notification wakes the renewal, which leaves the removed
	// worker out and closes its connection. The renewal every heartbeat
	// interval catches a lost notification.
	removalWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.WorkerRemovalsChannel, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for the worker removal listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for worker removal notifications", "error", err)
		os.Exit(1)
	}
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return removalWaker.CloseContext(ctx) })
	// A new intent's notification wakes every connection this instance
	// holds; the one that holds the worker's lease numbers and sends it. Each
	// connection also looks for unsent intents every heartbeat interval,
	// which catches a lost notification.
	intentWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.WorkerIntentsChannel, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for the worker intent listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for worker intent notifications", "error", err)
		os.Exit(1)
	}
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return intentWaker.CloseContext(ctx) })
	// A person's request that a worker run its checks again (the worker page)
	// wakes every instance; the one that holds the worker's lease takes it and
	// sends the worker RunChecks. Each renewal takes them too, which catches a
	// lost notification.
	checkRequestWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.WorkerCheckRequestsChannel, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for the worker check request listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for worker check request notifications", "error", err)
		os.Exit(1)
	}
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return checkRequestWaker.CloseContext(ctx) })
	workerCheckRequests := postgres.NewWorkerCheckRequests(pgDB)
	workerConnections := postgres.NewWorkerConnectionRepository(pgDB)
	workerSessions := workerconn.NewSessions(workerConnections, postgres.NewDatabaseClock(pgDB),
		domainworkerconn.NewJudge(cfg.Version, workerprotocol.AcceptedVersions()...), instance, logger,
		workerconn.WithRemovalSignal(removalWaker),
		workerconn.WithIntents(postgres.NewWorkerIntentSender(pgDB), intentWaker),
		workerconn.WithCheckRequests(workerCheckRequests, checkRequestWaker))
	// The workers' progress, exit records and logs settle the attempts they
	// run.
	workerReports := workerreports.New(workerreports.Deps{
		NewUoW: uowFactory, Uploader: logUploader, StopMetrics: stopMetrics,
		Intents: postgres.NewIntentNotifier(pgDB), Jobs: workerJobs, Outcomes: legOutcomes, Deadlines: recipeBuilder, Logger: logger,
		ErrorMessageMaxLen: cfg.ErrorMessageMaxLength,
	})
	// The files the workers' Jobs read and write: the worker asks for each
	// input and hands over each output by the id its Run's recipe gives it,
	// and only execution-controller knows where each one is stored.
	// One file store serves the workers' files and the ui's reads of stored
	// files, so the archive memory budget it holds is one.
	fileStore := s3adapter.NewFileStore(tenantFiles)
	workerFiles := workerfiles.New(workerfiles.Deps{NewUoW: uowFactory, Store: fileStore, Logger: logger})
	workerRegistrar := workerconn.NewRegistrar(workerPort.Tokens, workerPort.Authority, workerConnections, workerCertificateLifetime)
	// The live buffer has a Redis client of its own: a watch's read waits on
	// its connection for the next entry, which must never hold a connection
	// the stream consumers and the outbox need.
	liveRedis := pkgredis.NewClient(cfg.Redis)
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return liveRedis.Close() })
	liveOutput := liveoutput.New(liveoutput.Config{}, redis.NewLiveOutputBuffer(liveRedis, liveOutputMaxBytes, liveOutputTTL),
		redis.NewLiveNumbersStore(liveRedis, liveOutputTTL), postgres.NewAttemptWatchReader(pgDB), logger)
	// A person who opens the log of an attempt continuo keeps no copy of
	// reads it through the worker, from the customer's bucket: every instance
	// reads the requests of the log read relay, the one that holds the
	// worker's connection asks the worker, and the worker's answer passes
	// through the relay to the instance the person reached.
	logReadRelay := redis.NewLogReadRelay(liveRedis, logger, redis.LogReadStall)
	logReads := logreads.New(logreads.Config{}, logReadRelay, postgres.NewAttemptWatchReader(pgDB), workerSessions, logger)
	runWorker("log_read_requests", func(ctx context.Context) error { return logReadRelay.Requests(ctx, logReads.Take) })
	workerServer := workergrpc.NewServer(workerListener, workerPort.TLS, workerRegistrar, workerSessions,
		workergrpc.DefaultPacing(), logger, workergrpc.WithReports(workerReports), workergrpc.WithFiles(workerFiles),
		workergrpc.WithLiveOutput(liveOutput), workergrpc.WithLogReads(logReads),
		workergrpc.WithMaxJobSizes(workerconn.NewMaxJobSizes(uowFactory, instance)),
		workergrpc.WithQuotas(quotas.New(cfg.TenantQuotas, ecmetrics.NewQuotas(metricsReg))))
	runWorker("worker_lease_renewal", workerSessions.Run)
	// Every offlineStopsInterval, an attempt asked to stop whose worker stays
	// offline is settled stopped once no pod of it can run in the worker's
	// cluster.
	runWorker("offline_stops_settler", func(ctx context.Context) error {
		ticker := time.NewTicker(offlineStopsInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if _, err := workerReports.SettleStopsOfOfflineWorkers(ctx); err != nil {
					logger.Error("Settling the stopped attempts of offline workers failed", "error", err)
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	// Every earlierAttemptsInterval, each attempt an execution-controller of
	// an earlier version started itself is claimed from its tenant's worker,
	// which adopts its Job and follows it to its end.
	runWorker("earlier_attempts_claimer", func(ctx context.Context) error {
		ticker := time.NewTicker(earlierAttemptsInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if _, err := workerReports.ClaimEarlierAttempts(ctx); err != nil {
					logger.Error("Claiming the attempts no worker holds failed", "error", err)
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	// Every ecmodel.UnansweredRunCheckInterval, each attempt whose Run the
	// worker has not answered workerprotocol.UnansweredRunMargin after its
	// start-by time fails worker_offline or control_plane_unavailable, with
	// its Run withdrawn or a Stop of it written.
	runWorker("unanswered_runs_settler", func(ctx context.Context) error {
		ticker := time.NewTicker(ecmodel.UnansweredRunCheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if _, err := workerReports.FailUnansweredRuns(ctx); err != nil {
					logger.Error("Failing the unanswered Runs of workers failed", "error", err)
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	// Every dependentsdrop.CheckInterval, a seed load whose dependents drop
	// has not answered model.DependentsDropWait after it was written reports
	// each acknowledged object failed, the drop's Run withdrawn or a Stop of
	// it written.
	runWorker("overdue_drops_settler", func(ctx context.Context) error {
		ticker := time.NewTicker(dependentsdrop.CheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if _, err := workerReports.SettleOverdueDrops(ctx); err != nil {
					logger.Error("Settling the overdue dependents drops failed", "error", err)
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	// Serve runs in a plain goroutine; the shutdown handler asks every
	// control stream to leave, spread over a few seconds, and stops it once
	// they ended, each releasing its worker's lease. A
	// worker port that stops serving on its own fails liveness, so the pod
	// restarts instead of staying Ready with no worker port.
	liveReg.RegisterWorker("worker_port")
	go func() {
		err := workerServer.Start()
		liveReg.WorkerExited("worker_port", err)
		if err != nil {
			logger.Error("Worker port error", "error", err)
		}
	}()
	lifecycleManager.RegisterShutdownHandler(workerServer.Shutdown)

	// ---- the workers' metrics and the internal port ----

	// Every instance reads the workers' connections from the database, so
	// each exports the same values and a worker whose connection no instance
	// holds shows as offline on all of them. The ui reads the same rows
	// through the internal port.
	ecmetrics.NewWorkerCollector(metricsReg, workerConnections)
	// Failed-log erasure deletes the failed-log copies and result blocks
	// through the object-storage client's Deleter role and blanks the
	// failure text of the deployments, one statement at a time.
	failedLogErasure := failedlogerasure.New(failedlogerasure.Deps{
		Store: postgres.NewFailedLogErasureStore(pgDB, logger), Objects: s3adapter.NewFailedLogObjects(tenantFiles), Logger: logger,
	})
	internalServer := internalgrpc.NewServer(internalListener, workerConnections, logger,
		internalgrpc.WithLiveOutput(liveOutput), internalgrpc.WithLogReads(logReads), internalgrpc.WithCheckRequests(workerCheckRequests),
		internalgrpc.WithFailedLogErasure(failedLogErasure), internalgrpc.WithStoredFiles(fileStore))
	// Serve runs in a plain goroutine and the shutdown handler stops it. An
	// internal port that stops serving on its own fails liveness, so the pod
	// restarts instead of staying Ready with no internal port.
	liveReg.RegisterWorker("internal_port")
	go func() {
		err := internalServer.Start()
		liveReg.WorkerExited("internal_port", err)
		if err != nil {
			logger.Error("Internal port error", "error", err)
		}
	}()
	lifecycleManager.RegisterShutdownHandler(internalServer.Shutdown)

	// ---- consumers ----

	runConsumer("task_dispatch", taskDispatchConsumer)
	runConsumer("run_cancelled", runCancelledConsumer)
	runConsumer("validation_requested", validationReqConsumer)
	runConsumer("seed_build_requested", seedBuildReqConsumer)
	runConsumer("compile_requested", compileReqConsumer)
	runConsumer("table_check_requested", tableCheckReqConsumer)
	runConsumer("validation_result_teardown", validationResultTeardownConsumer)
	runConsumer("release_check_finished_teardown", releaseCheckFinishedTeardownConsumer)
	runConsumer("release_promoted_teardown", releasePromotedTeardownConsumer)
	runConsumer("release_rejected_teardown", releaseRejectedTeardownConsumer)

	// Everything is initialised and running: readiness may now turn true.
	startup.Done()

	<-lifecycleManager.Done()
	logger.Info("execution-controller component stopped")
}
