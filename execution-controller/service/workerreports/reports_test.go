package workerreports_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lockedRun is what one LockUnansweredRun call of scriptedDeployments
// returns: an attempt and the database's time of its transaction.
type lockedRun struct {
	run model.UnansweredRun
	now time.Time
}

// scriptedDeployments returns its runs in order, each once, leaving out the
// attempts skip names, and records every Save.
type scriptedDeployments struct {
	repository.DeploymentRepository
	runs  []lockedRun
	saved map[uuid.UUID]*model.Deployment
}

func (s *scriptedDeployments) LockUnansweredRun(_ context.Context, skip []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	skipped := map[uuid.UUID]bool{}
	for _, id := range skip {
		skipped[id] = true
	}
	for _, r := range s.runs {
		if !skipped[r.run.Deployment.ID()] {
			return r.run, r.now, true, nil
		}
	}
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (s *scriptedDeployments) Save(_ context.Context, d *model.Deployment) error {
	s.saved[d.ID()] = d
	return nil
}

// recordingIntents records the Runs withdrawn; the test's Runs are all unsent,
// so it writes no Stop.
type recordingIntents struct {
	repository.WorkerIntentRepository
	withdrawn map[uuid.UUID]pkgmodel.IntentWithdrawalReason
}

func (r *recordingIntents) WithdrawUnsentRun(_ context.Context, attempt uuid.UUID, because pkgmodel.IntentWithdrawalReason) (bool, error) {
	r.withdrawn[attempt] = because
	return true, nil
}

// heldDeployment holds one attempt, as the worker's report finds it.
type heldDeployment struct {
	repository.DeploymentRepository
	held *model.Deployment
}

func (h *heldDeployment) LoadForWorker(_ context.Context, id uuid.UUID) (*model.Deployment, error) {
	if h.held.ID() != id {
		return nil, sql.ErrNoRows
	}
	return h.held, nil
}

func (h *heldDeployment) Save(_ context.Context, d *model.Deployment) error {
	h.held = d
	return nil
}

type noStops struct{}

func (noStops) AttemptStopped() {}

type noNotify struct{}

func (noNotify) Notify(context.Context, workerconn.Identity) error { return nil }

// offlineRun is an unsent Run of an offline worker that had to start by
// startBy.
func offlineRun(t *testing.T, startBy time.Time) model.UnansweredRun {
	t.Helper()
	d := model.NewDeployment(command.DeployTask{TenantID: "acme", TaskID: uuid.NewString(), RunID: uuid.NewString(),
		JobName: "prod-fct-orders", NodeType: "dbt-model"}, nil, startBy.Add(-time.Minute))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", startBy))
	return model.UnansweredRun{Deployment: d, Worker: model.WorkerReach{OfflineSince: startBy.Add(-time.Hour)}}
}

// Every attempt of a pass is judged at the database's time when the pass
// began: an attempt whose own transaction reads a time past the late limit
// still fails worker_offline, as it was on time when the pass began, and an
// attempt that became due only during the pass is left for the next pass,
// neither failed nor counted.
func TestFailUnansweredRuns_JudgesEveryAttemptOfAPassAtItsStart(t *testing.T) {
	passStart := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	onTime := offlineRun(t, passStart.Add(-31*time.Second))
	lateByItsOwnClock := offlineRun(t, passStart.Add(-31*time.Second))
	dueLater := offlineRun(t, passStart.Add(-25*time.Second))
	deployments := &scriptedDeployments{saved: map[uuid.UUID]*model.Deployment{}, runs: []lockedRun{
		{onTime, passStart},
		{lateByItsOwnClock, passStart.Add(model.UnansweredRunJudgedLate + 5*time.Second)},
		{dueLater, passStart.Add(10 * time.Second)},
	}}
	intents := &recordingIntents{withdrawn: map[uuid.UUID]pkgmodel.IntentWithdrawalReason{}}
	svc := workerreports.New(workerreports.Deps{
		NewUoW: func() uow.UnitOfWork {
			return &fakes.FakeUnitOfWork{Deployments: deployments, WorkerIntents: intents, Outbox: &fakes.FakeOutboxRepository{}}
		},
		StopMetrics: noStops{}, Intents: noNotify{}, Logger: slog.New(slog.DiscardHandler),
	})

	failed, err := svc.FailUnansweredRuns(context.Background())

	require.NoError(t, err)
	assert.Equal(t, 2, failed)
	for _, run := range []model.UnansweredRun{onTime, lateByItsOwnClock} {
		d := deployments.saved[run.Deployment.ID()]
		require.NotNil(t, d)
		assert.Equal(t, pkgmodel.FailureReasonWorkerOffline, model.Classify(d.Facts()).Reason)
		assert.Equal(t, pkgmodel.IntentWithdrawalReasonWorkerOffline, intents.withdrawn[run.Deployment.ID()])
	}
	assert.NotContains(t, deployments.saved, dueLater.Deployment.ID(), "not due when the pass began")
	assert.NotContains(t, intents.withdrawn, dueLater.Deployment.ID())
}

// offlineScript finds one schema Job try of an offline worker in the pass's
// scan, and finds its worker reconnected by the time the try's own
// transaction locks it again (LockOfflineTry reports nothing), and records
// every Save.
type offlineScript struct {
	repository.DeploymentRepository
	stop  model.OfflineStop
	now   time.Time
	saved map[uuid.UUID]*model.Deployment
}

func (s *offlineScript) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return []model.OfflineStop{s.stop}, s.now, nil
}

func (s *offlineScript) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, s.now, false, nil
}

func (s *offlineScript) Save(_ context.Context, d *model.Deployment) error {
	s.saved[d.ID()] = d
	return nil
}

// A schema Job's try the pass found offline is not failed when its worker
// reconnected before the try's own transaction: the worker sends its exit
// record instead.
func TestSettleStopsOfOfflineWorkers_LeavesATryWhoseWorkerReconnectedMeanwhile(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	try, err := model.NewWorkerJob(model.ModeSchemaCreate, command.WorkerJob{TenantID: "acme", ReleaseID: "rel-1",
		CandidateSchema: "_candidate_rel_1", Gates: string(model.ModeValidation), Try: 1}, now.Add(-time.Hour))
	require.NoError(t, err)
	require.NoError(t, try.Reserve())
	require.NoError(t, try.AssignToWorker("worker", now.Add(-time.Hour)))
	deployments := &offlineScript{saved: map[uuid.UUID]*model.Deployment{}, now: now,
		stop: model.OfflineStop{Deployment: try, OfflineSince: now.Add(-time.Hour), JobDeadline: time.Minute}}
	svc := workerreports.New(workerreports.Deps{
		NewUoW: func() uow.UnitOfWork {
			return &fakes.FakeUnitOfWork{Deployments: deployments, Outbox: &fakes.FakeOutboxRepository{}}
		},
		StopMetrics: noStops{}, Intents: noNotify{}, Logger: slog.New(slog.DiscardHandler),
	})

	settled, err := svc.SettleStopsOfOfflineWorkers(context.Background())

	require.NoError(t, err)
	assert.Zero(t, settled)
	assert.Empty(t, deployments.saved, "the try is left for its worker's exit record")
}

// The memory limit the worker tells of an attempt is in every report published
// from then on, the final one included, whatever later messages leave out. The
// report of an attempt whose worker tells none does not name one.
func TestTheMemoryLimitTheWorkerTellsIsInEveryReport(t *testing.T) {
	acme := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}
	created, placed := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC), time.Date(2026, 12, 30, 10, 0, 1, 0, time.UTC)
	for name, c := range map[string]struct {
		first, record int64
		want          []any
	}{
		"told with the first message":            {1 << 30, 1 << 30, []any{1073741824.0, 1073741824.0, 1073741824.0}},
		"the exit record names none":             {1 << 30, 0, []any{1073741824.0, 1073741824.0, 1073741824.0}},
		"told with the exit record alone":        {0, 1 << 30, []any{nil, nil, 1073741824.0}},
		"a worker that does not know the limits": {0, 0, []any{nil, nil, nil}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			run := offlineRun(t, time.Now().Add(time.Hour))
			deployments, published := &heldDeployment{held: run.Deployment}, &fakes.FakeOutboxRepository{}
			svc := workerreports.New(workerreports.Deps{
				NewUoW:      func() uow.UnitOfWork { return &fakes.FakeUnitOfWork{Deployments: deployments, Outbox: published} },
				StopMetrics: noStops{}, Intents: noNotify{}, Logger: slog.New(slog.DiscardHandler),
			})
			attempt := run.Deployment.ID()

			require.NoError(t, svc.Progress(ctx, acme, workerconn.Progress{Attempt: attempt, AcceptedIntent: 1,
				Telemetry: workerconn.Telemetry{JobCreatedAt: &created, MemoryLimitBytes: c.first}}))
			require.NoError(t, svc.Progress(ctx, acme, workerconn.Progress{Attempt: attempt, AcceptedIntent: 1,
				Telemetry: workerconn.Telemetry{JobCreatedAt: &created, PodHasMachineAt: &placed, PodName: "p", MachineName: "m"}}))
			require.NoError(t, svc.Exit(ctx, acme, attempt, model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:one", JobSucceeded: true,
				Telemetry: workerconn.Telemetry{MemoryLimitBytes: c.record}}))

			var got []any
			for _, entry := range published.Entries() {
				_, raw, err := outbox.UnwrapTenant(entry.Payload)
				require.NoError(t, err)
				var report map[string]any
				require.NoError(t, json.Unmarshal(raw, &report))
				got = append(got, report["memory_limit_bytes"])
			}
			assert.Equal(t, c.want, got)
		})
	}
}
