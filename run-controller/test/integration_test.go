package test

import (
	"context"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/run-controller/adapters/cron"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	grpcserver "github.com/carolsimone/continuo/run-controller/internal/grpc"
	"github.com/carolsimone/continuo/run-controller/internal/grpc/failedlogerasureservice"
	"github.com/carolsimone/continuo/run-controller/internal/grpc/runservice"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/carolsimone/continuo/run-controller/service/failedlogerasure"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	ports "github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
	"github.com/carolsimone/continuo/run-controller/service/schedules"
	"github.com/carolsimone/continuo/run-controller/service/uow"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var (
	runClient runv1.RunServiceClient
	// runCommands serves the RunService commands of the server under test;
	// a test calls it directly to act for a tenant the gRPC edge does not
	// resolve.
	runCommands *svchandlers.RunCommands
	// scheduleService serves the schedule calls of the server under test; a
	// test calls it directly to act for a tenant the gRPC edge does not
	// resolve.
	scheduleService     *schedules.Service
	runControllerConn   *grpc.ClientConn
	runControllerServer *grpcserver.Server
	runControllerDB     *sqlx.DB
	// runControllerDSN is the connection string of runControllerDB's database,
	// for a test that listens on one of its channels.
	runControllerDSN string
)

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

// needServer ends t when the package has no database and so no server under
// test: it skips t, or fails it when REQUIRE_TEST_DEPS is set. Otherwise the
// tables are t's own (ownTables). A test that uses runClient, runCommands,
// scheduleService or runControllerDB calls it first.
func needServer(t *testing.T) {
	t.Helper()
	if runClient == nil {
		OpenPostgres(t)
		t.Fatal("the server under test did not start, though the database answers")
	}
	ownTables(t, runControllerDB)
}

// runTests starts a live gRPC run-controller server on the test database, shared by
// the tests of the package, and returns the exit code of the run. A database that
// is in use (checkUnused) ends the run before the first test, so the reason is
// printed once rather than by every test. Without a database it starts no server,
// and each test that needs either says so (needServer, setupPostgres).
// It holds the teardown in deferred calls, so they run before TestMain's os.Exit,
// on a failed setup as well as after the tests.
func runTests(m *testing.M) int {
	ctx := context.Background()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	db, err := openPostgres(ctx)
	if err != nil {
		return m.Run()
	}
	defer db.Close()
	if err := checkUnused(ctx, db); err != nil {
		logger.Error("The tests do not run on this database", "error", err)
		return 1
	}
	runControllerDB = db
	runControllerDSN, err = pkgconfig.LoadPostgres(&pkgconfig.Validator{}).DSN()
	if err != nil {
		logger.Error("Failed to build the connection string", "error", err)
		return 1
	}

	// ---- Build repositories ----
	schedulerRepo := postgres.NewRunRepository(db, logger)
	taskRepo := postgres.NewTaskCollection(db, logger)
	attemptRepo := postgres.NewTaskAttemptReadRepository(db)

	// ---- Build the RunService ----
	cronParser, err := cron.NewParser()
	if err != nil {
		logger.Error("Failed to build the cron parser", "error", err)
		return 1
	}
	clk := ports.SystemClock{}
	integrationUoWFactory := func() uow.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(db, clk, logger, cronParser)
	}
	runReadRepo := postgres.NewRunReadRepository(db)
	nodeRunsOf := func(tenantID string) postgres.NodeRunRepository {
		return postgres.NewNodeRunRepository(db, tenantID, logger)
	}
	runCommands = svchandlers.NewRunCommands(integrationUoWFactory, noRunMetrics{}, defaultPlanner, logger)
	scheduleService = schedules.New(
		postgres.NewScheduleRepository(db, nil, cronParser, logger),
		postgres.NewLiveScheduleModelRepository(db),
		schedulerRepo, cronParser, clk,
	)
	runService := runservice.NewServer(runservice.Reads{
		Runs:     runreads.NewRunDetails(schedulerRepo, postgres.NewTaskReadRepository(taskRepo)),
		Attempts: runreads.NewAttempts(attemptRepo, clk),
		Queries:  runreads.NewQueryLists(postgres.NewQueryListRepository(db, nil)),
		Nodes:    runreads.NewNodes(postgres.NewNodeReadRepository(nodeRunsOf), postgres.NewViewOutageRepository(db, nil), 24*time.Hour, clk),
		Graphs:   runreads.New(runReadRepo),
		Times:    runreads.NewScheduleTimes(postgres.NewTimedRunReadRepository(db), clk),
		Rebases:  runreads.NewRebasePreviewer(defaultPlanner, integrationUoWFactory, runReadRepo),

		SingleNodeRuns: svchandlers.NewSingleNodeRunPreviewer(defaultPlanner, integrationUoWFactory, logger),
	}, runCommands, scheduleService, logger)

	// ---- Create gRPC server on a random port ----
	grpcListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		logger.Error("Failed to bind the gRPC port", "error", err)
		return 1
	}
	runControllerServer = grpcserver.NewServer(grpcListener, runService, failedlogerasureservice.NewServer(failedlogerasure.New(integrationUoWFactory, failedlogerasure.DefaultBatchSize, logger), logger), logger, false)

	go func() {
		if err := runControllerServer.Start(); err != nil {
			logger.Error("gRPC server stopped", "error", err)
		}
	}()
	defer runControllerServer.Shutdown(ctx)
	time.Sleep(500 * time.Millisecond)

	// ---- Create gRPC client ----
	runControllerConn, err = grpc.NewClient(runControllerServer.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Error("Failed to create gRPC client", "error", err)
		return 1
	}
	defer runControllerConn.Close()
	runClient = runv1.NewRunServiceClient(runControllerConn)

	return m.Run()
}

// ============================================================================
// Integration tests
// ============================================================================

func TestRunService_StartAndCancelByName(t *testing.T) {
	needServer(t)
	t.Run("CancelActiveRun/success", func(t *testing.T) {
		ctx := context.Background()

		// Promote a release carrying the schedule, then start it: StartRun
		// creates a run of kind manual, which CancelActiveRun then cancels.
		promoteSchedules(t, runControllerDB, "daily-cancel-success")
		runID := startRun(t, "daily-cancel-success")

		// A manual start persists kind='manual', not 'cron'.
		assert.Equal(t, "manual", schedulerKind(t, runID))

		resp, err := runClient.CancelActiveRun(ctx, &runv1.CancelActiveRunRequest{
			RequestId:          uuid.NewString(),
			ScheduleName:       "daily-cancel-success",
			CancelledBy:        "user",
			CancellationReason: "manual stop",
		})
		require.NoError(t, err)
		assert.Equal(t, runID, resp.GetRunId())

		// The start dispatched the schedule's task, so the run is cancelling
		// until that attempt reports stopped.
		var stored string
		require.NoError(t, runControllerDB.GetContext(ctx, &stored,
			`SELECT status FROM runs WHERE run_id = $1`, runID))
		assert.Equal(t, "cancelling", stored)

		got, err := runClient.GetRun(ctx, &runv1.GetRunRequest{RunId: resp.GetRunId()})
		require.NoError(t, err)
		assert.Equal(t, "user", got.GetRun().GetCancelledBy())
		assert.Equal(t, "manual stop", got.GetRun().GetCancellationReason())
		assert.NotNil(t, got.GetRun().GetCancelledAt())
	})

	t.Run("CancelActiveRun/a_second_cancel_returns_the_cancelling_run", func(t *testing.T) {
		ctx := context.Background()

		promoteSchedules(t, runControllerDB, "daily-cancel-twice")
		runID := startRun(t, "daily-cancel-twice")
		_, err := runClient.CancelActiveRun(ctx, &runv1.CancelActiveRunRequest{
			RequestId: uuid.NewString(), ScheduleName: "daily-cancel-twice", CancelledBy: "alice", CancellationReason: "first",
		})
		require.NoError(t, err)
		type cancelRow struct {
			Status      string     `db:"status"`
			CancelledAt *time.Time `db:"cancelled_at"`
			CancelledBy *string    `db:"cancelled_by"`
			Reason      *string    `db:"cancellation_reason"`
		}
		var before cancelRow
		require.NoError(t, runControllerDB.GetContext(ctx, &before,
			`SELECT status, cancelled_at, cancelled_by, cancellation_reason FROM runs WHERE run_id = $1`, runID))
		require.Equal(t, "cancelling", before.Status)
		var outboxBefore int
		require.NoError(t, runControllerDB.GetContext(ctx, &outboxBefore,
			`SELECT count(*) FROM run_controller_outbox WHERE aggregate_id = $1`, runID))

		second, err := runClient.CancelActiveRun(ctx, &runv1.CancelActiveRunRequest{
			RequestId: uuid.NewString(), ScheduleName: "daily-cancel-twice", CancelledBy: "bob", CancellationReason: "second",
		})
		require.NoError(t, err)
		assert.Equal(t, runID, second.GetRunId())
		byID, err := runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: runID, CancelledBy: "bob"})
		require.NoError(t, err)
		assert.Equal(t, "alice", byID.GetRun().GetCancelledBy(), "the answer is the run as the first cancel left it")

		var after cancelRow
		require.NoError(t, runControllerDB.GetContext(ctx, &after,
			`SELECT status, cancelled_at, cancelled_by, cancellation_reason FROM runs WHERE run_id = $1`, runID))
		assert.Equal(t, before, after, "a second cancel changes nothing")
		var outboxAfter int
		require.NoError(t, runControllerDB.GetContext(ctx, &outboxAfter,
			`SELECT count(*) FROM run_controller_outbox WHERE aggregate_id = $1`, runID))
		assert.Equal(t, outboxBefore, outboxAfter, "a second cancel writes no outbox row")
	})

	t.Run("CancelActiveRun/no_active_run", func(t *testing.T) {
		ctx := context.Background()

		_, err := runClient.CancelActiveRun(ctx, &runv1.CancelActiveRunRequest{
			RequestId: uuid.NewString(), ScheduleName: "never-ran-" + uuid.NewString(),
		})
		require.Error(t, err)
		st, _ := status.FromError(err)
		assert.Equal(t, codes.FailedPrecondition, st.Code())
	})
}

// schedulerKind reads the persisted kind discriminator for a run directly from
// runs, bypassing the proto surface (which does not expose kind).
func schedulerKind(t *testing.T, scheduleID string) string {
	t.Helper()
	var kind string
	err := runControllerDB.GetContext(context.Background(), &kind,
		`SELECT kind FROM runs WHERE run_id = $1`, scheduleID)
	require.NoError(t, err)
	return kind
}
