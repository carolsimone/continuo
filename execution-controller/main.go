package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/adapters/http"
	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	"github.com/carolsimone/continuo/execution-controller/adapters/k8s"
	"github.com/carolsimone/continuo/execution-controller/adapters/k8s/watch"
	ecmetrics "github.com/carolsimone/continuo/execution-controller/adapters/metrics"
	"github.com/carolsimone/continuo/execution-controller/adapters/pki"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/publisher"
	"github.com/carolsimone/continuo/execution-controller/adapters/redis"
	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/config"
	ecmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	domainworkerconn "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/dependentsdrop"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/observer"
	"github.com/carolsimone/continuo/execution-controller/service/outcomes"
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
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	pkgretention "github.com/carolsimone/continuo/pkg/retention"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// consumerHandlerTimeout bounds each message handler invocation, so a hung
// handler eventually returns control to the read loop. Handlers do short DB
// writes and K8s API calls, and none waits for a Job; 60s far exceeds any
// legitimate invocation.
const consumerHandlerTimeout = 60 * time.Second

// cancelledRunsSweepInterval is how often the fences of runs cancelled longer
// ago than the replay horizon are deleted.
const cancelledRunsSweepInterval = time.Hour

// offlineStopsInterval is how often the attempts asked to stop whose worker
// stays offline are looked at, to settle each once no pod of it can run.
const offlineStopsInterval = 30 * time.Second

// workerCertificateLifetime is how long a worker certificate execution-controller
// signs stays valid. A worker registers again, before it connects, once a
// third or less of its certificate's validity is left; a connection already
// open stays open past the certificate's expiry.
const workerCertificateLifetime = 24 * time.Hour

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
	k8sClient, err := k8s.NewK8sClient(logger, cmdResolver, k8s.RateLimit{QPS: cfg.K8sClientQPS, Burst: cfg.K8sClientBurst}, cfg.JobTTL)
	if err != nil {
		logger.Error("Failed to create K8s client", "error", err)
		os.Exit(1)
	}

	// One watch on the Jobs and pods labelled app=dbt-job queues a Job's name
	// whenever either changes; the observer's workers take names off the
	// queue. It starts now so its caches fill while the rest boots.
	observations := watch.NewQueue()
	jobWatch, err := watch.New(k8sClient.Clientset(), cfg.K8sNamespace, observations)
	if err != nil {
		logger.Error("Failed to build the Job watch", "error", err)
		os.Exit(1)
	}
	jobWatch.Start(ctx)

	// A task's Job runs up to the start timeout plus the task's own timeout,
	// a release leg's up to the start timeout plus the install's task timeout.
	k8sDeployer := k8s.NewDeployer(k8sClient, cfg.K8sNamespace, cfg.JobStartTimeout, cfg.TaskTimeout)

	// The schema Jobs that create and drop a release check's candidate schema,
	// and the dependents drop after a late-binding seed load, are tries the worker runs: each is
	// handed to the tenant's worker in the transaction that decides it, and
	// execution-controller never connects to the warehouse.
	workerJobs := workerjobs.New(workerjobs.Deps{Recipes: k8sDeployer, Logger: logger})

	// The log uploader writes through the shared object-storage client as its
	// objectstore.Writer role. Static S3 keys when both are set; otherwise the
	// SDK's default credential chain (IAM role, workload identity).
	objectStore, err := objectstore.New(ctx, objectstore.ConfigFromS3(cfg.S3))
	if err != nil {
		logger.Error("Failed to build the object-storage client", "error", err)
		os.Exit(1)
	}
	logUploader := s3adapter.NewLogUploader(objectStore)

	cancelledRunsRepo := postgres.NewCancelledRunsRepository(pgDB)

	// A fresh unit of work per inbound message keeps concurrent handlers isolated.
	uowFactory := func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(pgDB, logger) }

	// The observer's series: attempts awaiting a pod stop, attempts reported
	// stopped, and Jobs deleted because no row deploys them.
	observerMetrics := ecmetrics.NewObserver(metricsReg)

	// ---- handlers and bindings ----

	// The Job control deletes the Jobs of stopped attempts and reads the logs
	// of finished ones.
	jobControl := k8s.NewJobControl(k8sClient, cfg.K8sNamespace)

	taskDispatchHandler := handlers.NewTaskDispatchHandler(jobWatch, jobWatch, cmdResolver, observerMetrics, cfg.SeedLoadMacro, logger,
		handlers.WithIntentNotifier(postgres.NewIntentNotifier(pgDB)))
	runCancelledHandler := handlers.NewRunCancelledHandler(jobWatch, jobControl, observerMetrics, logger,
		postgres.NewIntentNotifier(pgDB))
	validationReqHandler := handlers.NewValidationRequestedHandler(logger, workerJobs, postgres.NewIntentNotifier(pgDB))
	seedBuildReqHandler := handlers.NewSeedBuildRequestedHandler(logger, workerJobs, postgres.NewIntentNotifier(pgDB))
	schemaDrop := redis.NewSchemaDrop(uowFactory, handlers.NewSchemaTeardownHandler(logger, workerJobs, postgres.NewIntentNotifier(pgDB)))
	compileReqHandler := handlers.NewCompileRequestedHandler(logger)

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
		pgDB, k8sDeployer, jobWatch,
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
			ErrorMessageMaxLen: cfg.ErrorMessageMaxLength, StopMetrics: observerMetrics, Terminator: jobControl,
			// Every attempt of a task goes to the tenant's worker: the launch writes its
			// recipe into a Run intent and notifies every instance once it
			// commits. The worker may create the Job until the start timeout
			// has passed.
			Worker: &deployer.WorkerPath{
				Recipes: k8sDeployer,
				NewIntents: func(exec pkgoutbox.Executor) repository.WorkerIntentRepository {
					return postgres.NewWorkerIntentRepository(exec)
				},
				Notifier:     postgres.NewIntentNotifier(pgDB),
				StartTimeout: cfg.JobStartTimeout,
				Jobs:         workerJobs,
			}},
	)

	// Nothing creates or observes a Job until both caches have listed every
	// Job and pod once: until then an absence from the cache means nothing.
	if !jobWatch.WaitForCacheSync(ctx) {
		logger.Info("Shutdown requested while the Job watch synced")
		os.Exit(0)
	}
	runWorker("deploy_dispatcher", deployDispatcher.Run)

	// A release check leg's node outcome settles its leg: from the worker's
	// exit record, or, for a node whose Job execution-controller created
	// itself (a row with no worker_id), from the observer.
	legOutcomes := outcomes.NewRecorder(logger)

	// The observer follows every created Job to its end: it records what each
	// attempt shows, ends one that cannot start, and reports its result once
	// its pods are finished or gone. Every minute it queues every started
	// deployment again.
	attemptObserver := observer.New(observer.Config{
		StartTimeout:       cfg.JobStartTimeout,
		ErrorMessageMaxLen: cfg.ErrorMessageMaxLength,
		LogTailLines:       int64(cfg.LogTailLines),
	}, observer.Deps{
		NewUoW:      uowFactory,
		Observed:    postgres.NewObservedDeployments(pgDB, logger),
		Cancelled:   cancelledRunsRepo,
		Cache:       jobWatch,
		Lookup:      jobWatch,
		Terminator:  jobControl,
		Logs:        jobControl,
		Uploader:    logUploader,
		Queue:       observations,
		Outcomes:    legOutcomes,
		Metrics:     observerMetrics,
		StopMetrics: observerMetrics,
		Logger:      logger,
	})
	runWorker("observer", attemptObserver.Run)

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
	// connection closes. The instance is named by its pod's host name.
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
	workerConnections := postgres.NewWorkerConnectionRepository(pgDB)
	workerSessions := workerconn.NewSessions(workerConnections,
		domainworkerconn.NewJudge(cfg.Version, workerprotocol.ProtocolVersion), instance, logger,
		workerconn.WithRemovalSignal(removalWaker),
		workerconn.WithIntents(postgres.NewWorkerIntentSender(pgDB), intentWaker))
	// The workers' progress, exit records and logs settle the attempts they
	// run, as the observer settles the attempts execution-controller runs.
	workerReports := workerreports.New(workerreports.Deps{
		NewUoW: uowFactory, Uploader: logUploader, StopMetrics: observerMetrics,
		Intents: postgres.NewIntentNotifier(pgDB), Jobs: workerJobs, Outcomes: legOutcomes, Logger: logger,
		ErrorMessageMaxLen: cfg.ErrorMessageMaxLength,
	})
	// The files the workers' Jobs read and write: the worker asks for each
	// input and hands over each output by the id its Run's recipe gives it,
	// and only execution-controller knows where each one is stored.
	workerFiles := workerfiles.New(workerfiles.Deps{NewUoW: uowFactory, Store: s3adapter.NewFileStore(objectStore), Logger: logger})
	workerRegistrar := workerconn.NewRegistrar(workerPort.Token, workerPort.Authority, workerConnections, workerCertificateLifetime)
	workerServer, err := workergrpc.NewServer(fmt.Sprintf(":%d", cfg.WorkerGRPCPort), workerPort.TLS, workerRegistrar, workerSessions,
		workergrpc.DefaultPacing(), logger, workergrpc.WithReports(workerReports), workergrpc.WithFiles(workerFiles))
	if err != nil {
		logger.Error("Failed to open the worker port", "port", cfg.WorkerGRPCPort, "error", err)
		os.Exit(1)
	}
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
	internalServer, err := internalgrpc.NewServer(fmt.Sprintf(":%d", cfg.InternalGRPCPort), workerConnections, logger)
	if err != nil {
		logger.Error("Failed to open the internal port", "port", cfg.InternalGRPCPort, "error", err)
		os.Exit(1)
	}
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
	runConsumer("validation_result_teardown", validationResultTeardownConsumer)
	runConsumer("release_check_finished_teardown", releaseCheckFinishedTeardownConsumer)
	runConsumer("release_promoted_teardown", releasePromotedTeardownConsumer)
	runConsumer("release_rejected_teardown", releaseRejectedTeardownConsumer)

	// Everything is initialised and running: readiness may now turn true.
	startup.Done()

	<-lifecycleManager.Done()
	logger.Info("execution-controller component stopped")
}
