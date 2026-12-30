//go:build integration

package workergrpc_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/publisher"
	"github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/outbox"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// wakeSignal is an intent signal a test fires by hand.
type wakeSignal struct{ ch chan struct{} }

func (w wakeSignal) Wake() <-chan struct{} { return w.ch }

type noStops struct{}

func (noStops) AttemptStopped() {}

// startWork serves a worker port that sends intents and takes the worker's
// reports.
func startWork(t testing.TB, extra ...workergrpc.Option) (*harness, wakeSignal, *objectstoretest.Memory) {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	signal := wakeSignal{ch: make(chan struct{}, 1)}
	logs := objectstoretest.NewMemory("continuo")
	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	reports := workerreports.New(workerreports.Deps{
		NewUoW:   func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, quiet) },
		Uploader: s3.NewLogUploader(logs), StopMetrics: noStops{}, Logger: quiet,
		Jobs: workerjobs.New(workerjobs.Deps{Recipes: dropRecipes{}, Logger: quiet}),
	})
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0",
		[]workerconn.Option{workerconn.WithIntents(postgres.NewWorkerIntentSender(db), signal)},
		append([]workergrpc.Option{workergrpc.WithReports(reports)}, extra...))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = h.sessions.Run(ctx) }()
	return h, signal, logs
}

// taskReady and dispatched are the two moments run-controller stamped on every
// attempt assignToWorker stores.
var (
	taskReady  = time.Date(2026, 12, 26, 8, 0, 0, 123456000, time.UTC)
	dispatched = time.Date(2026, 12, 26, 8, 0, 3, 500000000, time.UTC)
)

// assignToWorker stores an attempt of tenant default handed to its worker, with
// its unnumbered Run intent.
func assignToWorker(t testing.TB, db *sqlx.DB) *model.Deployment {
	t.Helper()
	return assignToWorkerOf(t, db, "default")
}

// assignToWorkerOf is assignToWorker for tenant's worker, named worker.
func assignToWorkerOf(t testing.TB, db *sqlx.DB, tenant string) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, slog.Default())
	d := model.NewDeployment(command.DeployTask{TenantID: tenant, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1",
		ReleaseID: "rel-9f2c4e71", TaskReadyAt: &taskReady, DispatchedAt: &dispatched}, nil, time.Now())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddRun(ctx, domain.RunIntent{
		Identity: domain.Identity{TenantID: tenant, WorkerID: "worker"}, Attempt: d.ID(), StartBy: *d.StartBy(),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask,
			StartTimeoutSeconds: 900, DeadlineSeconds: 4500},
			Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/sales@sha256:aa", Profile: recipe.ProfileBase}}},
	}))
	return d
}

// recvIntent reads messages until an intent arrives, skipping heartbeats.
func recvIntent(t testing.TB, stream workerv1.WorkerConnection_AttemptsClient) *workerv1.Intent {
	t.Helper()
	for {
		m, err := stream.Recv()
		require.NoError(t, err)
		if in := m.GetIntent(); in != nil {
			return in
		}
	}
}

func recvExitStored(t testing.TB, stream workerv1.WorkerConnection_AttemptsClient) *workerv1.ExitStored {
	t.Helper()
	for {
		m, err := stream.Recv()
		require.NoError(t, err)
		if es := m.GetExitStored(); es != nil {
			return es
		}
	}
}

// connectWithoutSnapshot says Hello and takes Welcome; the worker's snapshot
// is left to the test.
func connectWithoutSnapshot(t testing.TB, h *harness, cert *tls.Certificate, doneUpTo uint64) (workerv1.WorkerConnection_AttemptsClient, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)
	hi := hello("worker", 1)
	hi.GetHello().DoneUpTo = doneUpTo
	require.NoError(t, stream.Send(hi))
	welcome, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, welcome.GetWelcome().GetAccepted())
	return stream, cancel
}

func snapshotDone() *workerv1.FromWorker {
	return &workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_SnapshotDone{SnapshotDone: &workerv1.SnapshotDone{}}}
}

// snapshotOf is the progress of an attempt in the worker's snapshot.
func snapshotOf(attempt string, accepted uint64) *workerv1.FromWorker {
	m := progress(attempt, accepted, 0)
	m.GetProgress().Snapshot = true
	return m
}

// connectHolding connects and sends the snapshot of a worker that holds the
// attempts listed.
func connectHolding(t testing.TB, h *harness, cert *tls.Certificate, doneUpTo uint64, listed ...*model.Deployment) (workerv1.WorkerConnection_AttemptsClient, context.CancelFunc) {
	t.Helper()
	stream, cancel := connectWithoutSnapshot(t, h, cert, doneUpTo)
	for _, d := range listed {
		require.NoError(t, stream.Send(snapshotOf(d.ID().String(), 1)))
	}
	require.NoError(t, stream.Send(snapshotDone()))
	return stream, cancel
}

// connect connects and sends the snapshot of a worker that holds nothing.
func connect(t testing.TB, h *harness, cert *tls.Certificate, doneUpTo uint64) (workerv1.WorkerConnection_AttemptsClient, context.CancelFunc) {
	t.Helper()
	return connectHolding(t, h, cert, doneUpTo)
}

// pumpIntents reads the stream in a goroutine of its own and delivers each
// intent on the channel it returns, which closes when the stream ends: a test
// that waits for an intent that may never come reads the channel with
// nextIntent, so no second reader competes for the stream.
func pumpIntents(stream workerv1.WorkerConnection_AttemptsClient) <-chan *workerv1.Intent {
	out := make(chan *workerv1.Intent, 16)
	go func() {
		defer close(out)
		for {
			m, err := stream.Recv()
			if err != nil {
				return
			}
			if in := m.GetIntent(); in != nil {
				out <- in
			}
		}
	}()
	return out
}

// nextIntent returns the next intent within d, or nil when none arrives.
func nextIntent(intents <-chan *workerv1.Intent, d time.Duration) *workerv1.Intent {
	select {
	case in := <-intents:
		return in
	case <-time.After(d):
		return nil
	}
}

func progress(attempt string, accepted, doneUpTo uint64) *workerv1.FromWorker {
	return &workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Progress{Progress: &workerv1.Progress{
		Attempt: attempt, AcceptedIntent: accepted, DoneUpTo: doneUpTo}}}
}

func exit(attempt, digest string, exitCode int32) *workerv1.FromWorker {
	return &workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Exit{Exit: &workerv1.Exit{
		Version: 1, Attempt: attempt, Digest: digest, Ending: "none", Intent: 1,
		Containers: []*workerv1.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: exitCode,
			StartedAt: timestamppb.Now(), FinishedAt: timestamppb.Now()}}}}}
}

// dropRecipes writes a one-container recipe named after a dependents drop's
// Job.
type dropRecipes struct{}

func (dropRecipes) WorkerJobRecipe(_ model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: job.JobName, StartTimeoutSeconds: 30, DeadlineSeconds: 40},
		Containers: []recipe.Container{{Name: "drop-dependents", Image: "runtime@sha256:aa", Profile: recipe.ProfileNonroot}}}, nil
}

// assignSeedToWorker stores an attempt of tenant default's seed
// analytics.fx_rates on a late-binding warehouse, whose operator acknowledged
// bi.fx_rates_report, handed to its worker.
func assignSeedToWorker(t testing.TB, db *sqlx.DB) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, slog.Default())
	d := model.NewDeployment(command.DeployTask{TenantID: "default", TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fx_rates",
		JobName: "prod-fx-rates-" + uuid.NewString()[:6], NodeType: "dbt-seed", ImageTag: "v1",
		DependentsCheck: &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.LateBinding,
			Relation: "analytics.fx_rates", Acknowledged: []string{"bi.fx_rates_report"}}}, nil, time.Now())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
	return d
}

// A late-binding seed load with acknowledged objects to drop is answered
// ExitStored at once: its report waits for the dependents drop, whose Run
// goes to the same worker, and no transaction waits for the drop.
func TestALateBindingSeedLoadIsAnsweredStoredWhileItsReportWaitsForTheDrop(t *testing.T) {
	h, signal, _ := startWork(t)
	cert := h.register(t, "worker")
	seed := assignSeedToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()

	start := timestamppb.Now()
	block := `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"analytics.fx_rates",` +
		`"op":"dependents_check","mode":"check","engine_family":"late_binding","drop_semantics":"late_binding","completeness":"best_effort",` +
		`"checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":true}]}`
	seedExit := exit(seed.ID().String(), "sha256:seed", 0)
	seedExit.GetExit().JobSucceeded = true
	seedExit.GetExit().Containers = append([]*workerv1.ContainerEnd{{Name: "dependents-check", Init: true, Terminated: true,
		StartedAt: start, FinishedAt: start, ResultBlock: block}}, seedExit.GetExit().Containers...)
	require.NoError(t, stream.Send(seedExit))

	stored := recvExitStored(t, stream)
	assert.Equal(t, seed.ID().String(), stored.GetAttempt())
	var status string
	require.NoError(t, h.db.Get(&status, `SELECT status FROM deployments WHERE id = $1`, seed.ID()))
	assert.NotEqual(t, "done", status, "the load's report waits for the drop")

	signal.ch <- struct{}{}
	dropRun := recvIntent(t, stream).GetRun()
	require.NotNil(t, dropRun, "the drop's Run goes to the seed load's worker")
	assert.Nil(t, dropRun.GetTaskAttempt(), "a dependents drop is no attempt of a task")
	var dropFor string
	require.NoError(t, h.db.Get(&dropFor, `SELECT job_params->>'drop_for' FROM deployments WHERE id = $1`, dropRun.GetAttempt()))
	assert.Equal(t, seed.ID().String(), dropFor)
	assert.Equal(t, "drop-dependents", dropRun.GetRecipe().GetContainers()[0].GetName())
}

// After Welcome the instance numbers the worker's unsent Run and sends it,
// with its recipe and the lease's epoch; the worker's progress and its exit
// record settle the attempt, and the record is answered ExitStored. A Run
// with an answer is never sent again.
func TestTheWorkerGetsItsRunAndItsReportsSettleTheAttempt(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)

	in := recvIntent(t, stream)
	assert.Equal(t, uint64(1), in.GetNumber())
	assert.Equal(t, uint64(1), in.GetEpoch())
	run := in.GetRun()
	require.NotNil(t, run)
	assert.Equal(t, d.ID().String(), run.GetAttempt())
	assert.Equal(t, d.JobName(), run.GetRecipe().GetJob().GetName())
	assert.Equal(t, "dbt-job", run.GetRecipe().GetContainers()[0].GetName())
	assert.WithinDuration(t, *d.StartBy(), run.GetStartBy().AsTime(), time.Millisecond)
	names := &workerv1.TaskAttempt{Tenant: "default", Project: "sales", Schema: "analytics", Table: "fct_orders",
		Schedule: "daily", Run: d.Command().RunID, Task: d.Command().TaskID, Number: 0, Release: "rel-9f2c4e71",
		TaskReadyAt: timestamppb.New(taskReady), DispatchedAt: timestamppb.New(dispatched)}
	assert.Truef(t, proto.Equal(names, run.GetTaskAttempt()),
		"the Run names the attempt and the two moments only run-controller stamps: want %v, got %v", names, run.GetTaskAttempt())

	require.NoError(t, stream.Send(progress(d.ID().String(), 1, 1)))
	require.NoError(t, stream.Send(exit(d.ID().String(), "sha256:one", 0)))
	stored := recvExitStored(t, stream)
	assert.Equal(t, d.ID().String(), stored.GetAttempt())
	assert.Equal(t, "sha256:one", stored.GetDigest())

	var row struct {
		Status   string `db:"status"`
		Outcome  string `db:"outcome"`
		DoneUpTo int64  `db:"done_up_to"`
	}
	require.NoError(t, h.db.Get(&row, `SELECT d.status, d.outcome, c.done_up_to FROM deployments d, worker_connections c
		WHERE d.id = $1 AND c.worker_id = 'worker'`, d.ID()))
	assert.Equal(t, "done", row.Status)
	assert.Equal(t, "ok", row.Outcome)
	assert.Equal(t, int64(1), row.DoneUpTo)

	// A new connection that knows of no "done up to" is not sent the Run of
	// an attempt that has its answer.
	cancel()
	stream2, cancel2 := connect(t, h, cert, 0)
	defer cancel2()
	second := assignToWorker(t, h.db)
	h.sessions.WakeAll()
	next := recvIntent(t, stream2)
	assert.Equal(t, uint64(2), next.GetNumber(), "numbers have no gaps")
	assert.Equal(t, second.ID().String(), next.GetRun().GetAttempt())
}

// The moments the worker tells of an attempt cross the connection while it runs
// and leave by the outbox for task.status.updated:v1: each report carries the
// moments, in milliseconds, the pod's name and the machine's name told by then,
// and nothing for what was not told.
func TestTheWorkersMomentsReachTheAttemptsPublishedReports(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()
	require.Equal(t, uint64(1), recvIntent(t, stream).GetNumber())
	at := func(milliseconds int) *time.Time {
		return new(time.Date(2026, 12, 23, 9, 0, 0, milliseconds*1_000_000, time.UTC))
	}
	told := &workerv1.AttemptTelemetry{}
	tell := func(running bool, add func()) {
		add()
		m := progress(d.ID().String(), 1, 1)
		m.GetProgress().Telemetry = proto.CloneOf(told)
		if running {
			m.GetProgress().Running = &workerv1.ContainerRunning{Container: "dbt-job", Main: true, Since: timestamppb.New(*at(2000))}
		}
		require.NoError(t, stream.Send(m))
	}

	tell(false, func() { told.JobCreatedAt, told.MemoryLimitBytes = timestamppb.New(*at(380)), 1<<30 })
	tell(false, func() {
		told.PodHasMachineAt, told.PodName, told.MachineName = timestamppb.New(*at(904)), "prod-fct-orders-x7k2m", "machine-1"
	})
	tell(true, func() { told.MainContainerStartedAt = timestamppb.New(*at(2310)) })
	tell(false, func() { told.CodeStartedAt = timestamppb.New(*at(10_655)) })
	tell(false, func() { told.RuntimeExitedAt = timestamppb.New(*at(29_902)) })
	require.NoError(t, stream.Send(exit(d.ID().String(), "sha256:one", 0)))
	recvExitStored(t, stream)

	type report struct {
		Status                                                                                pkgmodel.AttemptStatus
		JobCreatedAt, PodHasMachineAt, MainContainerStartedAt, CodeStartedAt, RuntimeExitedAt *time.Time
		Pod, Machine                                                                          string
		MemoryLimitBytes                                                                      int64
	}
	var got []report
	for _, r := range publishedReports(t, h.db, d.Command().TaskID) {
		got = append(got, report{Status: r.Status, JobCreatedAt: r.JobCreatedAt, PodHasMachineAt: r.PodHasMachineAt,
			MainContainerStartedAt: r.MainContainerStartedAt, CodeStartedAt: r.CodeStartedAt, RuntimeExitedAt: r.RuntimeExitedAt,
			Pod: r.PodName, Machine: r.MachineName, MemoryLimitBytes: r.MemoryLimitBytes})
	}
	want := report{Status: pkgmodel.AttemptStatusQueued, JobCreatedAt: at(380), MemoryLimitBytes: 1 << 30}
	var all []report
	then := func(change func(r *report)) {
		change(&want)
		all = append(all, want)
	}
	then(func(*report) {})
	then(func(r *report) { r.PodHasMachineAt, r.Pod, r.Machine = at(904), "prod-fct-orders-x7k2m", "machine-1" })
	then(func(r *report) { r.Status, r.MainContainerStartedAt = pkgmodel.AttemptStatusRunning, at(2310) })
	then(func(r *report) { r.CodeStartedAt = at(10_655) })
	then(func(r *report) { r.RuntimeExitedAt = at(29_902) })
	then(func(r *report) { r.Status = pkgmodel.AttemptStatusSucceeded })
	assert.Equal(t, all, got)
}

// The exit record carries what the attempt's node telemetry adds up to, and the
// report that tells the outcome has all of it. A number the record leaves out is
// left out of the report too.
func TestTheNodeTelemetryOfTheExitRecordReachesTheFinalReport(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	whole, killed := assignToWorker(t, h.db), assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()

	m := exit(whole.ID().String(), "sha256:one", 0)
	m.GetExit().NodeTelemetry = &workerv1.NodeTelemetry{
		CpuTime: durationpb.New(6412345 * time.Microsecond), MemoryPeakBytes: new(int64(412876800)),
		RuntimeStart: durationpb.New(8086488 * time.Microsecond), WarehouseTime: durationpb.New(16300512 * time.Microsecond),
		RuntimeWork: durationpb.New(3197 * time.Millisecond),
		QueryTotals: []*workerv1.QueryTotals{
			{Kind: "SELECT", Count: 2, Time: durationpb.New(300512 * time.Microsecond), Rows: new(int64(14))},
			{Kind: "CREATE", Count: 1, Time: durationpb.New(16 * time.Second)},
		},
		Queries: []*workerv1.ListedQuery{
			{Position: 1, Kind: "SELECT", Table: "information_schema.tables", SentAfter: durationpb.New(5500 * time.Millisecond),
				Time: durationpb.New(250512 * time.Microsecond), Rows: new(int64(14)), BeforeCodeStart: true},
			{Position: 2, Kind: "CREATE", Table: "analytics.fct_orders", SentAfter: durationpb.New(9125 * time.Millisecond), Time: durationpb.New(16 * time.Second)},
			{Position: 3, Kind: "SELECT", SentAfter: durationpb.New(25750 * time.Millisecond), Time: durationpb.New(50 * time.Millisecond), Failed: true},
		},
	}
	require.NoError(t, stream.Send(m))
	recvExitStored(t, stream)
	m = exit(killed.ID().String(), "sha256:two", 137)
	m.GetExit().NodeTelemetry = &workerv1.NodeTelemetry{MemoryPeakBytes: new(int64(268435456))}
	require.NoError(t, stream.Send(m))
	recvExitStored(t, stream)

	reports := publishedReports(t, h.db, whole.Command().TaskID)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	assert.Equal(t, &pkgevents.NodeTelemetry{
		CPUTimeSeconds: new(6.412345), MemoryPeakBytes: new(int64(412876800)),
		RuntimeStartSeconds: new(8.086488), WarehouseTimeSeconds: new(16.300512), RuntimeWorkSeconds: new(3.197),
		QueryTotals: []pkgevents.QueryTotals{
			{Kind: "SELECT", Count: 2, TimeSeconds: 0.300512, Rows: new(int64(14))},
			{Kind: "CREATE", Count: 1, TimeSeconds: 16},
		},
		Queries: []pkgevents.ListedQuery{
			{Position: 1, Kind: "SELECT", Table: "information_schema.tables", SentAfterSeconds: 5.5, TimeSeconds: 0.250512, Rows: new(int64(14)), BeforeCodeStart: true},
			{Position: 2, Kind: "CREATE", Table: "analytics.fct_orders", SentAfterSeconds: 9.125, TimeSeconds: 16},
			{Position: 3, Kind: "SELECT", SentAfterSeconds: 25.75, TimeSeconds: 0.05, Failed: true},
		},
	}, reports[0].NodeTelemetry)
	reports = publishedReports(t, h.db, killed.Command().TaskID)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, &pkgevents.NodeTelemetry{MemoryPeakBytes: new(int64(268435456))}, reports[0].NodeTelemetry)
}

// A Progress is told once, and storing it can fail, as when the database does
// not answer. The exit record tells the same again and is sent until it is
// stored, so the attempt's last report carries what no stored Progress told.
func TestTheExitRecordTellsWhatALostProgressTold(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()
	require.Equal(t, uint64(1), recvIntent(t, stream).GetNumber())
	created := time.Date(2026, 12, 23, 9, 0, 0, 380_000_000, time.UTC)
	placed := time.Date(2026, 12, 23, 9, 0, 0, 904_000_000, time.UTC)

	m := exit(d.ID().String(), "sha256:one", 0)
	m.GetExit().Telemetry = &workerv1.AttemptTelemetry{JobCreatedAt: timestamppb.New(created), PodHasMachineAt: timestamppb.New(placed),
		PodName: "prod-fct-orders-x7k2m", MachineName: "machine-1", MemoryLimitBytes: 1 << 30}
	require.NoError(t, stream.Send(m))
	recvExitStored(t, stream)

	reports := publishedReports(t, h.db, d.Command().TaskID)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	assert.Equal(t, &created, reports[0].JobCreatedAt)
	assert.Equal(t, &placed, reports[0].PodHasMachineAt)
	assert.Equal(t, "prod-fct-orders-x7k2m", reports[0].PodName)
	assert.Equal(t, "machine-1", reports[0].MachineName)
	assert.Equal(t, int64(1<<30), reports[0].MemoryLimitBytes)
}

// Postgres stores no zero byte in a text, and a node may print one. The exit
// record is stored with � in its place, so the attempt ends: one that failed
// and tells of the zero byte, and one that succeeded.
func TestAnExitRecordWithAZeroByteInItsTextsIsStored(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	failed, succeeded := assignToWorker(t, h.db), assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer time.AfterFunc(10*time.Second, cancel).Stop()
	defer cancel()
	withZeroBytes := func(d *model.Deployment, digest string, exitCode int32) *workerv1.FromWorker {
		m := exit(d.ID().String(), digest, exitCode)
		e := m.GetExit()
		e.LastLines, e.ResultBlock, e.PlatformText = "reading page 1\x00\nlast line", "result\x00block", "platform\x00text"
		e.Containers[0].Reason, e.Containers[0].Message, e.Containers[0].ResultBlock = "Err\x00or", "container\x00message", "container\x00block"
		e.Files = []*workerv1.FileEnd{{File: "parse-cache", State: "failed", Detail: "file\x00detail"}}
		return m
	}

	require.NoError(t, stream.Send(withZeroBytes(failed, "sha256:failed", 1)))
	assert.Equal(t, "sha256:failed", recvExitStored(t, stream).GetDigest())
	require.NoError(t, stream.Send(withZeroBytes(succeeded, "sha256:succeeded", 0)))
	assert.Equal(t, "sha256:succeeded", recvExitStored(t, stream).GetDigest())

	reports := publishedReports(t, h.db, failed.Command().TaskID)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, "reading page 1�\nlast line", reports[0].ErrorMessage)
	reports = publishedReports(t, h.db, succeeded.Command().TaskID)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	for _, d := range []*model.Deployment{failed, succeeded} {
		var facts string
		require.NoError(t, h.db.Get(&facts, `SELECT facts::text FROM deployments WHERE id = $1`, d.ID()))
		assert.Contains(t, facts, "reading page 1�")
		assert.Contains(t, facts, "file�detail")
	}
}

// A result block is JSON, which writes a zero byte of its message as \u0000. The
// attempt's message, taken from the block, has U+FFFD there, and keeps a
// backslash before "u0000", which is no zero byte.
func TestAnExitRecordWhoseResultBlockTellsOfAZeroByteIsStored(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer time.AfterFunc(10*time.Second, cancel).Stop()
	defer cancel()
	m := exit(d.ID().String(), "sha256:one", 1)
	m.GetExit().ResultBlock = `{"schema_version":1,"status":"error","message":"bad value a\u0000b in C:\\u0000"}`

	require.NoError(t, stream.Send(m))
	recvExitStored(t, stream)

	reports := publishedReports(t, h.db, d.Command().TaskID)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, "bad value a�b in C:\\u0000", reports[0].ErrorMessage)
}

// publishedReports sends the outbox's rows to the Redis of make test-go, as
// execution-controller does, and returns the reports of task it finds on
// task.status.updated:v1, which it deletes when the test ends.
func publishedReports(t *testing.T, db *sqlx.DB, task string) []pkgevents.TaskStatusReport {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		testdeps.Unavailable(t, "REDIS_ADDR not set — skipping the published reports")
	}
	client := goredis.NewClient(&goredis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	relay := outbox.NewProcessor(db, postgres.OutboxTable, publisher.NewOutboxPublisher(client, slog.Default()), nil, slog.Default(),
		outbox.ProcessorConfig{})
	require.NoError(t, relay.ProcessBatch(ctx))

	key := pkgredis.Key(streams.TaskStatusUpdatedV1)
	entries, err := client.XRange(ctx, key, "-", "+").Result()
	require.NoError(t, err)
	var reports []pkgevents.TaskStatusReport
	for _, e := range entries {
		fields := make(map[string]string, len(e.Values))
		for name, value := range e.Values {
			fields[name], _ = value.(string)
		}
		_, report, err := pkgevents.DecodeTaskStatusReport(fields)
		if err != nil || report.TaskID != task {
			continue
		}
		t.Cleanup(func() { client.XDel(ctx, key, e.ID) })
		reports = append(reports, report)
	}
	return reports
}

// A notification of a new intent reaches the connection that holds the
// worker's lease, which sends it at once.
func TestANotifiedIntentIsSentAtOnce(t *testing.T) {
	h, signal, _ := startWork(t)
	cert := h.register(t, "worker")
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()

	d := assignToWorker(t, h.db)
	signal.ch <- struct{}{}

	in := recvIntent(t, stream)
	assert.Equal(t, d.ID().String(), in.GetRun().GetAttempt())
}

// A Run is sent again after a reconnect while its attempt has no answer and
// its number is above the worker's "done up to".
func TestAnUnansweredRunIsSentAgainAfterAReconnect(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	require.Equal(t, uint64(1), recvIntent(t, stream).GetNumber())
	cancel()

	stream2, cancel2 := connect(t, h, cert, 0)
	defer cancel2()
	again := recvIntent(t, stream2)
	assert.Equal(t, uint64(1), again.GetNumber())
	assert.Equal(t, d.ID().String(), again.GetRun().GetAttempt())
}

// The worker delivers an attempt's log on a stream of its own, and
// execution-controller answers where it stored it.
func TestTheWorkerDeliversALog(t *testing.T) {
	h, _, logs := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	up, err := h.dial(t, cert).Deliver(context.Background())
	require.NoError(t, err)
	require.NoError(t, up.Send(&workerv1.FileChunk{Attempt: d.ID().String(), Kind: "log", Data: []byte("Running with dbt\n")}))
	require.NoError(t, up.Send(&workerv1.FileChunk{Data: []byte("Completed successfully")}))
	stored, err := up.CloseAndRecv()

	require.NoError(t, err)
	assert.Empty(t, stored.GetRefused())
	assert.Equal(t, model.LogKey(d), stored.GetLocation())
	log, err := logs.Get(context.Background(), objectstore.Ref{Key: model.LogKey(d)}, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, "Running with dbt\nCompleted successfully", string(log))

	other, err := h.dial(t, cert).Deliver(context.Background())
	require.NoError(t, err)
	require.NoError(t, other.Send(&workerv1.FileChunk{Attempt: d.ID().String(), Kind: "manifest", Data: []byte("x")}))
	refused, err := other.CloseAndRecv()
	require.NoError(t, err)
	assert.NotEmpty(t, refused.GetRefused(), "a kind of file execution-controller does not take")
}

// execution-controller sends no intent before it has handled the end of the
// worker's snapshot, so a Run never reaches a worker whose view of its own
// Jobs execution-controller has not yet compared with its own.
func TestNoIntentIsSentBeforeTheSnapshotEnds(t *testing.T) {
	h, signal, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connectWithoutSnapshot(t, h, cert, 0)
	defer cancel()
	signal.ch <- struct{}{}
	intents := pumpIntents(stream)

	assert.Nil(t, nextIntent(intents, 700*time.Millisecond), "an intent before the snapshot's end")

	require.NoError(t, stream.Send(snapshotDone()))
	in := nextIntent(intents, 10*time.Second)
	require.NotNil(t, in)
	assert.Equal(t, d.ID().String(), in.GetRun().GetAttempt())
	assert.Equal(t, uint64(1), in.GetNumber())
}

// An attempt the worker accepted that its snapshot does not list lost its Job
// while the worker pod was down: its failure is reported at the snapshot's
// end, and its Stop reaches the worker as the next intent after the Run the
// worker already acted on, never the Run again.
func TestASnapshotThatLeavesOutAnAcceptedAttemptFailsItAndSendsItsStop(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	require.Equal(t, uint64(1), recvIntent(t, stream).GetNumber())
	require.NoError(t, stream.Send(progress(d.ID().String(), 1, 1)))
	require.Eventually(t, func() bool {
		var accepted bool
		require.NoError(t, h.db.Get(&accepted, `SELECT deployed_at IS NOT NULL FROM deployments WHERE id = $1`, d.ID()))
		return accepted
	}, 5*time.Second, 50*time.Millisecond)
	cancel()

	stream2, cancel2 := connect(t, h, cert, 1)
	defer cancel2()
	in := recvIntent(t, stream2)
	require.NotNil(t, in.GetStop(), "the next intent is the Stop, not the Run again: %v", in)
	assert.Equal(t, d.ID().String(), in.GetStop().GetAttempt())
	assert.Equal(t, uint64(2), in.GetNumber())
	assert.Equal(t, uint64(2), in.GetEpoch())

	var status string
	require.NoError(t, h.db.Get(&status, `SELECT status FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "done", status)
	reported := lastStatusReport(t, h.db)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reported.Status)
	assert.Equal(t, string(pkgmodel.FailureReasonJobMissing), reported.FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInfra), reported.FailureClass)
}

// lastStatusReport is the attempt report execution-controller wrote last.
func lastStatusReport(t testing.TB, db *sqlx.DB) pkgevents.TaskStatusReport {
	t.Helper()
	var payload []byte
	require.NoError(t, db.Get(&payload, `SELECT payload FROM execution_outbox WHERE event_type = $1 ORDER BY created_at DESC LIMIT 1`,
		event.EventTypeTaskStatusReport))
	_, raw, err := outbox.UnwrapTenant(payload)
	require.NoError(t, err)
	var report pkgevents.TaskStatusReport
	require.NoError(t, json.Unmarshal(raw, &report))
	return report
}

// An attempt the snapshot lists is kept, and its Run is not sent again.
func TestASnapshotThatListsAnAcceptedAttemptKeepsIt(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	require.Equal(t, uint64(1), recvIntent(t, stream).GetNumber())
	require.NoError(t, stream.Send(progress(d.ID().String(), 1, 1)))
	cancel()

	stream2, cancel2 := connectHolding(t, h, cert, 1, d)
	defer cancel2()
	assert.Nil(t, nextIntent(pumpIntents(stream2), 700*time.Millisecond), "no Stop and no second Run")
	var status string
	require.NoError(t, h.db.Get(&status, `SELECT status FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "starting", status)
}

// Stop and Claim intents carry their attempt, in the order they were
// numbered.
func TestStopAndClaimIntentsReachTheWorkerWithTheirAttempt(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	stopped, claimed := assignToWorker(t, h.db), assignToWorker(t, h.db)
	id := domain.Identity{TenantID: "default", WorkerID: "worker"}
	repo := postgres.NewWorkerIntentRepository(h.db)
	require.NoError(t, repo.AddStop(context.Background(), id, stopped.ID()))
	require.NoError(t, repo.AddClaim(context.Background(), id, claimed.ID()))
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()

	var kinds []string
	for i := 0; i < 4; i++ {
		in := recvIntent(t, stream)
		assert.Equal(t, uint64(i+1), in.GetNumber())
		switch {
		case in.GetRun() != nil:
			kinds = append(kinds, "run")
		case in.GetStop() != nil:
			kinds = append(kinds, "stop "+in.GetStop().GetAttempt())
		case in.GetClaim() != nil:
			kinds = append(kinds, "claim "+in.GetClaim().GetAttempt())
		}
	}
	assert.Equal(t, []string{"run", "run", "stop " + stopped.ID().String(), "claim " + claimed.ID().String()}, kinds)
}

// claimedAttempt stores an acknowledged attempt of tenant default that
// execution-controller lost its record of and rebuilt waiting for the worker,
// with its Claim.
func claimedAttempt(t testing.TB, db *sqlx.DB) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	d := model.NewClaimedDeployment(command.DeployTask{TenantID: "default", TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders", Attempt: 1,
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1"}, nil, "worker", time.Now())
	added, err := postgres.NewDeploymentsRepository(db, slog.Default()).AddAttempt(ctx, d)
	require.NoError(t, err)
	require.True(t, added)
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddClaim(ctx, domain.Identity{TenantID: "default", WorkerID: "worker"}, d.ID()))
	return d
}

// A Claim reaches the worker, and a worker that holds nothing of the attempt
// answers with an exit record whose ending is unknown_attempt: the attempt is
// lost, which run-controller retries.
func TestAClaimOfAnAttemptTheWorkerKnowsNothingOfEndsItLost(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := claimedAttempt(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()

	in := recvIntent(t, stream)
	require.NotNil(t, in.GetClaim())
	assert.Equal(t, d.ID().String(), in.GetClaim().GetAttempt())
	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Exit{Exit: &workerv1.Exit{
		Version: 1, Attempt: d.ID().String(), Digest: "sha256:unknown", Ending: "unknown_attempt", Intent: in.GetNumber(),
		DoneUpTo: in.GetNumber(), PlatformText: "the worker holds no Job and no exit record of the attempt"}}}))
	assert.Equal(t, "sha256:unknown", recvExitStored(t, stream).GetDigest())

	reported := lastStatusReport(t, h.db)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reported.Status)
	assert.Equal(t, string(pkgmodel.FailureReasonAttemptLost), reported.FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInfra), reported.FailureClass)
}

// A worker that holds the claimed attempt answers with its progress and exit
// record, which settle it as they settle any attempt.
func TestAClaimOfAnAttemptTheWorkerHoldsIsAnsweredWithItsProgressAndExit(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := claimedAttempt(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()
	in := recvIntent(t, stream)
	require.NotNil(t, in.GetClaim())

	require.NoError(t, stream.Send(progress(d.ID().String(), 4, in.GetNumber())))
	require.NoError(t, stream.Send(exit(d.ID().String(), "sha256:held", 0)))
	recvExitStored(t, stream)

	var row struct {
		Status     string `db:"status"`
		Accepted   bool   `db:"accepted"`
		ExitDigest string `db:"exit_digest"`
	}
	require.NoError(t, h.db.Get(&row, `SELECT status, deployed_at IS NOT NULL AS accepted, exit_digest FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "done", row.Status)
	assert.True(t, row.Accepted, "the worker's progress records the Job it holds")
	assert.Equal(t, "sha256:held", row.ExitDigest)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, lastStatusReport(t, h.db).Status)
}

// A snapshot lists an attempt by a Progress that names no accepted intent when
// the worker holds only its record, as it does for an attempt whose Job
// vanished: the attempt is kept, not failed as job_missing, even when its
// record has not been stored (here it is not even sent), and no Stop is
// written.
func TestASnapshotThatListsAnAttemptWithoutAnAcceptedIntentKeepsIt(t *testing.T) {
	h, _, _ := startWork(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, cert, 0)
	require.Equal(t, uint64(1), recvIntent(t, stream).GetNumber())
	require.NoError(t, stream.Send(progress(d.ID().String(), 1, 1)))
	require.Eventually(t, func() bool {
		var accepted bool
		require.NoError(t, h.db.Get(&accepted, `SELECT deployed_at IS NOT NULL FROM deployments WHERE id = $1`, d.ID()))
		return accepted
	}, 5*time.Second, 50*time.Millisecond)
	cancel()

	stream2, cancel2 := connectWithoutSnapshot(t, h, cert, 1)
	defer cancel2()
	require.NoError(t, stream2.Send(snapshotOf(d.ID().String(), 0)))
	require.NoError(t, stream2.Send(snapshotDone()))

	assert.Nil(t, nextIntent(pumpIntents(stream2), 700*time.Millisecond), "no Stop is sent")
	var status string
	require.NoError(t, h.db.Get(&status, `SELECT status FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "starting", status, "the listed attempt is kept")
	var stops int
	require.NoError(t, h.db.Get(&stops, `SELECT count(*) FROM worker_intents WHERE kind = 'stop'`))
	assert.Zero(t, stops)
}
