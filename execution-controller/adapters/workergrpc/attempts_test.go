//go:build integration

package workergrpc_test

import (
	"context"
	"crypto/tls"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// wakeSignal is an intent signal a test fires by hand.
type wakeSignal struct{ ch chan struct{} }

func (w wakeSignal) Wake() <-chan struct{} { return w.ch }

type noStops struct{}

func (noStops) AttemptStopped()  {}
func (noStops) JobReaped(string) {}

type noTerminator struct{}

func (noTerminator) DeleteJob(context.Context, string) error { return nil }

// startWork serves a worker port that sends intents and takes the worker's
// reports.
func startWork(t *testing.T) (*harness, wakeSignal, *fakes.FakeLogUploader) {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	signal := wakeSignal{ch: make(chan struct{}, 1)}
	uploader := &fakes.FakeLogUploader{}
	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	reports := workerreports.New(workerreports.Deps{
		NewUoW:   func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, quiet) },
		Uploader: uploader, Terminator: noTerminator{}, StopMetrics: noStops{}, Logger: quiet,
	})
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0",
		[]workerconn.Option{workerconn.WithIntents(postgres.NewWorkerIntentSender(db), signal)},
		[]workergrpc.Option{workergrpc.WithReports(reports)})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = h.sessions.Run(ctx) }()
	return h, signal, uploader
}

// assignToWorker stores an attempt of tenant default handed to its worker, with
// its unnumbered Run intent.
func assignToWorker(t *testing.T, db *sqlx.DB) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, slog.Default())
	d := model.NewDeployment(command.DeployTask{TenantID: "default", TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1"}, nil, time.Now())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddRun(ctx, domain.RunIntent{
		Identity: domain.Identity{TenantID: "default", WorkerID: "worker"}, Attempt: d.ID(), StartBy: *d.StartBy(),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask,
			StartTimeoutSeconds: 900, DeadlineSeconds: 4500},
			Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/sales@sha256:aa", Profile: recipe.ProfileBase}}},
	}))
	return d
}

// recvIntent reads messages until an intent arrives, skipping heartbeats.
func recvIntent(t *testing.T, stream workerv1.WorkerConnection_AttemptsClient) *workerv1.Intent {
	t.Helper()
	for {
		m, err := stream.Recv()
		require.NoError(t, err)
		if in := m.GetIntent(); in != nil {
			return in
		}
	}
}

func recvExitStored(t *testing.T, stream workerv1.WorkerConnection_AttemptsClient) *workerv1.ExitStored {
	t.Helper()
	for {
		m, err := stream.Recv()
		require.NoError(t, err)
		if es := m.GetExitStored(); es != nil {
			return es
		}
	}
}

func connect(t *testing.T, h *harness, cert *tls.Certificate, doneUpTo uint64) (workerv1.WorkerConnection_AttemptsClient, context.CancelFunc) {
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
	h, _, uploader := startWork(t)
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
	assert.Equal(t, "Running with dbt\nCompleted successfully", uploader.LastContent)

	other, err := h.dial(t, cert).Deliver(context.Background())
	require.NoError(t, err)
	require.NoError(t, other.Send(&workerv1.FileChunk{Attempt: d.ID().String(), Kind: "manifest", Data: []byte("x")}))
	refused, err := other.CloseAndRecv()
	require.NoError(t, err)
	assert.NotEmpty(t, refused.GetRefused(), "a kind of file execution-controller does not take")
}
