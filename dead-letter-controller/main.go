package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	grpcadapter "github.com/carolsimone/continuo/dead-letter-controller/adapters/grpc"
	"github.com/carolsimone/continuo/dead-letter-controller/adapters/http"
	dlmetrics "github.com/carolsimone/continuo/dead-letter-controller/adapters/metrics"
	"github.com/carolsimone/continuo/dead-letter-controller/adapters/postgres"
	redisadapter "github.com/carolsimone/continuo/dead-letter-controller/adapters/redis"
	"github.com/carolsimone/continuo/dead-letter-controller/config"
	"github.com/carolsimone/continuo/dead-letter-controller/domain/deadletter"
	"github.com/carolsimone/continuo/dead-letter-controller/service/handlers"
	"github.com/carolsimone/continuo/dead-letter-controller/service/ports"
	"github.com/carolsimone/continuo/dead-letter-controller/service/trimmer"
	"github.com/carolsimone/continuo/dead-letter-controller/service/uow"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/lifecycle"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/portbind"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	pkgretention "github.com/carolsimone/continuo/pkg/retention"
	"github.com/carolsimone/continuo/pkg/streams"
)

// outboxHeartbeatStale is the liveness budget for the outbox processor's Run
// loop. An idle loop turns at least once per pkgoutbox.FallbackTick (5s), so 60s
// is comfortably above it: a wedged (not exited) processor trips within a
// minute, while an idle-but-live one never does.
const outboxHeartbeatStale = 60 * time.Second

// expireInterval is how often the expirer deletes dead letters whose original
// message has left the replay horizon.
const expireInterval = time.Hour

// dbPool bounds the Postgres pool when DB_MAX_OPEN_CONNS / DB_MAX_IDLE_CONNS
// are unset: two connections per stream consumer, plus the outbox relay, the
// expirer, gRPC requests and the retention sweeper's lock connection.
var dbPool = pkgconfig.PoolConfig{MaxOpenConns: 12, MaxIdleConns: 5}

// redriveContract is the contract dead letters are listed and redriven under:
// the streams and consumer groups pkg/streams declares, and its retired streams.
func redriveContract() deadletter.Contract {
	return deadletter.NewContract(streams.Groups, streams.Retired)
}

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
	if err := cfg.Validate(); err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	pool, err := pkgdb.EffectivePool(cfg.Postgres.Pool, dbPool)
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if err := config.RequireTrimPoolCapacity(cfg.TrimEnabled, pool.MaxOpenConns); err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	logger.Info("Starting dead-letter-controller component")
	if cfg.Maintenance {
		logger.Warn("Maintenance mode is on: RedriveDeadLetters is refused; listing and the stream trim loop keep running")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The lifecycle manager drives the ordered graceful shutdown (stop intake →
	// drain tracked goroutines → close infra); the liveness registry tracks
	// background workers and feeds the /ready and /livez probes.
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

	// Start the HTTP health server before any dependency is reachable. /health
	// is a plain process-up probe; /ready also fails on a dependency outage
	// (stops traffic) while /livez fails only on a dead or wedged worker
	// (restarts the pod). The startup gate holds /ready false until every
	// consumer and server below is running.
	startup := liveReg.AddStartupGate()
	healthServer := http.NewServer(cfg.HTTPPort, liveReg, logger)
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

	// Initialize PostgreSQL connection.
	db, err := pkgdb.Connect(ctx, cfg.Postgres, dbPool, pkgdb.DefaultStartupPolicy(), logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for Postgres")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	logger.Info("PostgreSQL connection established")
	metricsReg.WatchDB(db.DB, cfg.Postgres.DB)
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		logger.Info("Closing database connection")
		return db.Close()
	})

	// Initialize the Redis client. Redis is a separate workload that may still
	// be starting (or its Service not yet resolvable) when this process boots,
	// so wait for it with backoff instead of exiting on the first refused dial.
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
		logger.Info("Closing Redis client")
		return redisClient.Close()
	})

	// Cached dependency probes feed /ready. They run at most once per TTL so the
	// readiness endpoint stays cheap under Kubernetes probe traffic; a failed
	// ping flips readiness until the dependency recovers.
	liveReg.AddProbe("redis", 5*time.Second, func(ctx context.Context) error {
		return redisClient.Ping(ctx).Err()
	})
	liveReg.AddProbe("postgres", 5*time.Second, func(ctx context.Context) error {
		return db.PingContext(ctx)
	})

	// Start the outbox relay backed by pkg/outbox. It publishes this component's
	// redrive rows to their original streams through RedrivePublisher, and its
	// own terminal publish failures become outbox.dead_letter:v1 entries. The
	// relay wakes on the notification a committed insert sends.
	outboxWaker, err := pkgoutbox.NewPostgresWaker(ctx, cfg.Postgres.DSN, postgres.OutboxTable, logger)
	if errors.Is(err, context.Canceled) {
		logger.Info("Shutdown requested while waiting for the outbox listener")
		os.Exit(0)
	}
	if err != nil {
		logger.Error("Failed to listen for outbox notifications", "error", err)
		os.Exit(1)
	}
	// Closing the listener can wait on a connection attempt in progress, so the
	// handler stops waiting at the shutdown deadline.
	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error { return outboxWaker.CloseContext(ctx) })
	outboxMetrics := pkgoutbox.NewMetrics(metricsReg)
	outboxProc := pkgoutbox.NewProcessor(
		db,
		postgres.OutboxTable,
		redisadapter.NewRedrivePublisher(redisClient),
		nil, // terminal failures dead-letter through the processor's built-in writer
		logger,
		pkgoutbox.ProcessorConfig{Tick: pkgoutbox.FallbackTick, BatchSize: 100, Waker: outboxWaker, Observer: outboxMetrics},
	)
	outboxMetrics.Watch(outboxProc)
	liveReg.RegisterWorker("outbox_processor")
	liveReg.AddWorkerProbe("outbox_processor_heartbeat", 10*time.Second, func(context.Context) error {
		return outboxProc.Healthy(outboxHeartbeatStale)
	})
	lifecycleManager.Go(func() {
		err := outboxProc.Run(ctx)
		if errors.Is(err, context.Canceled) {
			err = nil // clean stop on shutdown
		}
		liveReg.WorkerExited("outbox_processor", err)
		if err != nil {
			logger.Error("Outbox processor exited", "error", err)
		}
	})

	// Retention sweeper — prunes processed dead_letter_outbox rows past the
	// retention window so the table does not grow unbounded.
	retentionSweeper := pkgretention.NewSweeper(
		[]pkgretention.Target{pkgoutbox.OutboxRetentionTarget(db, postgres.OutboxTable, logger)},
		pkgretention.Config{},
		logger,
	)
	go retentionSweeper.Run(ctx)

	// Application objects.
	clock := ports.SystemClock{}
	repo := postgres.NewDeadLetterRepository(db)
	obs := dlmetrics.New(metricsReg, repo)
	recorder := handlers.NewRecorder(repo, obs, logger)
	contract := redriveContract()
	query := handlers.NewQuery(repo, contract)
	redriver := handlers.NewRedriver(func() uow.UnitOfWork { return postgres.NewUnitOfWork(db, logger) }, clock, obs,
		contract, logger)
	expirer := handlers.NewExpirer(repo, clock, obs, logger)
	lifecycleManager.Go(func() { expirer.Run(ctx, expireInterval) })

	// Stream consumers. The component's own dead-letter consumers run WITHOUT
	// dead-lettering: a store failure must leave the entry pending so it is
	// stored once the store recovers, never dead-lettered onto itself (which
	// would loop).
	consumerBinding := redisadapter.NewConsumerDeadLetterBinding(recorder, clock)
	outboxBinding := redisadapter.NewOutboxDeadLetterBinding(recorder, clock)
	runConsumer("consumer_dead_letters", pkgredis.NewStreamConsumer(redisClient, streams.ConsumerDeadLetterV1,
		streams.DeadLetterControllerConsumerDeadLetters, consumerBinding.Handle, logger, pkgredis.WithoutDeadLetters()))
	runConsumer("outbox_dead_letters", pkgredis.NewStreamConsumer(redisClient, streams.OutboxDeadLetterV1,
		streams.DeadLetterControllerOutboxDeadLetters, outboxBinding.Handle, logger, pkgredis.WithoutDeadLetters()))

	// Stream trim loop. Every stream consumer group the contract declares is
	// watched for lag, and the loop trims each stream to what its groups still
	// need. It holds a Postgres advisory lock, so only one replica trims at a time.
	// Watch is idempotent, so the component's own two groups registered above are harmless to repeat.
	for stream, groups := range streams.Groups {
		for _, g := range groups {
			metricsReg.Consumers().Watch(stream, g)
		}
	}
	dlmetrics.WatchStreams(metricsReg, redisClient, streams.All)
	trimObs := dlmetrics.NewTrim(metricsReg, obs)
	if cfg.TrimEnabled {
		t := trimmer.New(trimmer.Config{Retention: cfg.StreamRetention, Groups: streams.Groups, Retired: streams.Retired},
			redisadapter.NewStreamInspector(redisClient), repo, postgres.NewAdvisoryLock(db), clock, trimObs, logger)
		lifecycleManager.Go(func() { t.Run(ctx, trimmer.Interval) })
	} else {
		logger.Warn("Stream trimming is disabled (STREAM_TRIM_ENABLED=false): streams grow until trimmed by hand")
	}

	// gRPC server. Serve runs in a plain goroutine the drain step does not wait
	// on; the shutdown handler stops it. Wrapping Start in a tracked
	// lifecycleManager.Go goroutine while a shutdown handler also stops the same
	// receiver would deadlock the drain (TestLifecycleGoNeverWrapsAServerStart).
	grpcServer := grpcadapter.NewServer(grpcListener, query, redriver, logger, cfg.Maintenance)
	lifecycleManager.RegisterShutdownHandler(grpcServer.Shutdown)
	go func() {
		if err := grpcServer.Start(); err != nil {
			logger.Error("gRPC server error", "error", err)
		}
	}()

	lifecycleManager.RegisterShutdownHandler(func(ctx context.Context) error {
		return healthServer.Shutdown(ctx)
	})

	// Everything is initialised and serving: readiness may now turn true.
	startup.Done()

	logger.Info("dead-letter-controller component started successfully",
		"grpc_port", cfg.GRPCPort,
		"http_port", cfg.HTTPPort,
	)

	// Block until the graceful-shutdown sequence has fully completed.
	<-lifecycleManager.Done()
	logger.Info("dead-letter-controller component stopped")
}
