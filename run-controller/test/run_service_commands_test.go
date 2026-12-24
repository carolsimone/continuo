package test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/commandrequest"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
)

// commandRecords counts the command records stored under requestID, in every
// tenant.
func commandRecords(t *testing.T, requestID string) int {
	t.Helper()
	return countOf(t, runControllerDB, `SELECT count(*) FROM command_requests WHERE request_id = $1`, requestID)
}

// outboxRowsOf counts the outbox rows runID's transactions wrote.
func outboxRowsOf(t *testing.T, runID string) int {
	t.Helper()
	return countOf(t, runControllerDB, `SELECT count(*) FROM run_controller_outbox WHERE aggregate_id = $1`, runID)
}

// runStatusOf reads the status of runID.
func runStatusOf(t *testing.T, runID string) string {
	t.Helper()
	var s string
	require.NoError(t, runControllerDB.Get(&s, `SELECT status FROM runs WHERE run_id = $1`, runID))
	return s
}

// endCancelled records runID cancelled, as the report of its last stopped
// attempt would, and releases its tasks' node leases.
func endCancelled(t *testing.T, runID string) {
	t.Helper()
	_, err := runControllerDB.Exec(`UPDATE runs SET status = 'cancelled', completed_at = $2 WHERE run_id = $1`, runID, time.Now())
	require.NoError(t, err)
	releaseLeasesOf(t, runControllerDB, uuid.MustParse(runID))
}

// startRun starts a run of schedule through RunService under a request id of
// its own.
func startRun(t *testing.T, schedule string) string {
	t.Helper()
	resp, err := runClient.StartRun(context.Background(), &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: schedule})
	require.NoError(t, err)
	return resp.GetRunId()
}

// requireReused asserts err is the refusal of a request id sent again with
// other parameters.
func requireReused(t *testing.T, err error) {
	t.Helper()
	require.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
	assert.Equal(t, "request_id reused with different parameters", status.Convert(err).Message())
}

func TestStartRun_ARetryReturnsTheSameRun(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-start-retry"
	promoteSchedules(t, runControllerDB, schedule)
	requestID := uuid.NewString()

	first, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: schedule})
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, first.GetRunId()) })
	dispatched := outboxRowsOf(t, first.GetRunId())
	require.Equal(t, 1, dispatched, "the run dispatched the schedule's one node")
	again, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: schedule})
	require.NoError(t, err, "a retry answers with the first call's run, though the schedule now has an active run")
	assert.Equal(t, first.GetRunId(), again.GetRunId())
	spelled, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: schedule, Operation: "run"})
	require.NoError(t, err, "an empty operation is read as run")
	assert.Equal(t, first.GetRunId(), spelled.GetRunId())

	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE schedule_name = $1`, schedule))
	assert.Equal(t, 1, commandRecords(t, requestID))
	assert.Equal(t, dispatched, outboxRowsOf(t, first.GetRunId()), "a replay writes no outbox row")

	_, err = runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: schedule, Operation: "build"})
	requireReused(t, err)
	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE schedule_name = $1`, schedule))
	assert.Equal(t, dispatched, outboxRowsOf(t, first.GetRunId()), "a refused reuse writes no outbox row")
}

// Two identical StartRun calls sent at once serialise on their request id:
// one creates the run and the other answers with it, so the run, its command
// record and its dispatch exist once.
func TestStartRun_TwoConcurrentIdenticalCallsStartOneRun(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-start-concurrent"
	promoteSchedules(t, runControllerDB, schedule)
	req := &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: schedule}

	var (
		wg    sync.WaitGroup
		ids   [2]string
		errs  [2]error
		start = make(chan struct{})
	)
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := runClient.StartRun(ctx, req)
			ids[i], errs[i] = resp.GetRunId(), err
		}()
	}
	close(start)
	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	t.Cleanup(func() { finishRun(t, ids[0]) })
	assert.Equal(t, ids[0], ids[1], "both calls answer with the one run")
	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE schedule_name = $1`, schedule))
	assert.Equal(t, 1, commandRecords(t, req.GetRequestId()))
	assert.Equal(t, 1, outboxRowsOf(t, ids[0]), "the run's one node is dispatched once")
}

// A refused call stores nothing: the same request id sent once the refusal
// no longer holds is evaluated afresh and starts a run.
func TestStartRun_ARefusedCallStoresNothing(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-start-refused"
	promoteSchedules(t, runControllerDB, schedule)
	active := startRun(t, schedule)
	requestID := uuid.NewString()

	_, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: schedule})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Zero(t, commandRecords(t, requestID))

	finishRun(t, active)
	retry, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: schedule})
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, retry.GetRunId()) })
	assert.NotEqual(t, active, retry.GetRunId())
	assert.Equal(t, 1, commandRecords(t, requestID))
}

// A request id is a tenant's own: the same id sent for two tenants starts a
// run in each.
func TestStartRun_TheSameRequestIDInTwoTenantsIsTwoRuns(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	other := newEdgeTenant(t, runControllerDB)
	_, err := runControllerDB.Exec(`UPDATE runs SET status = 'failed', completed_at = $3 WHERE tenant_id = $1 AND run_id = $2`, other.id, other.runID, time.Now())
	require.NoError(t, err)
	releaseLeasesOf(t, runControllerDB, other.runID)
	const schedule = "rs-two-tenants"
	promoteSchedules(t, runControllerDB, schedule)
	requestID := uuid.New()
	alice := identity.FromUserID("okta|alice")

	mine, err := runCommands.StartRun(ctx, svchandlers.StartRunCommand{
		TenantID: pkgevents.DefaultTenantID, RequestID: requestID, ScheduleName: schedule, Initiator: alice,
	})
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, mine.RunID.String()) })
	theirs, err := runCommands.StartRun(ctx, svchandlers.StartRunCommand{
		TenantID: other.id, RequestID: requestID, ScheduleName: other.schedule, Initiator: alice,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = runControllerDB.Exec(`DELETE FROM run_controller_outbox WHERE aggregate_id = $1`, theirs.RunID)
	})

	assert.False(t, mine.Replayed)
	assert.False(t, theirs.Replayed, "another tenant's record of the id is not a repeat")
	assert.NotEqual(t, mine.RunID, theirs.RunID)
	var tenantOf string
	require.NoError(t, runControllerDB.Get(&tenantOf, `SELECT tenant_id FROM runs WHERE run_id = $1`, theirs.RunID))
	assert.Equal(t, other.id, tenantOf)
	assert.Equal(t, 2, commandRecords(t, requestID.String()))
}

// failedSource starts a run of schedule and records it failed with its task
// failed, so a rerun or a rebase can restart it.
func failedSource(t *testing.T, schedule string) string {
	t.Helper()
	src := startRun(t, schedule)
	_, err := runControllerDB.Exec(`UPDATE tasks SET status = 'failed', attempt = 2 WHERE run_id = $1`, src)
	require.NoError(t, err)
	finishRun(t, src)
	return src
}

func TestStartRerun_ARetryReturnsTheSameRun(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-rerun-retry"
	promoteSchedules(t, runControllerDB, schedule)
	src := failedSource(t, schedule)
	requestID := uuid.NewString()

	first, err := runClient.StartRerun(ctx, &runv1.StartRerunRequest{RequestId: requestID, SourceRunId: src})
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, first.GetRunId()) })
	again, err := runClient.StartRerun(ctx, &runv1.StartRerunRequest{RequestId: requestID, SourceRunId: src})
	require.NoError(t, err)
	assert.Equal(t, first.GetRunId(), again.GetRunId())
	assert.Equal(t, schedule, first.GetScheduleName())
	assert.Equal(t, schedule, again.GetScheduleName(), "a replay answers with the run's schedule name")
	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE source_run_id = $1`, src))

	_, err = runClient.StartRebase(ctx, &runv1.StartRebaseRequest{RequestId: requestID, SourceRunId: src})
	requireReused(t, err)
}

func TestStartRebase_ARetryReturnsTheSameRun(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-rebase-retry"
	live := promoteSchedules(t, runControllerDB, schedule)
	src := failedSource(t, schedule)
	requestID := uuid.NewString()
	req := &runv1.StartRebaseRequest{RequestId: requestID, SourceRunId: src, ExpectedReleaseId: live.ReleaseID}

	first, err := runClient.StartRebase(ctx, req)
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, first.GetRunId()) })
	again, err := runClient.StartRebase(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, first.GetRunId(), again.GetRunId())
	assert.Equal(t, schedule, again.GetScheduleName())
	assert.Equal(t, "rebase", schedulerKind(t, first.GetRunId()))

	_, err = runClient.StartRebase(ctx, &runv1.StartRebaseRequest{
		RequestId: requestID, SourceRunId: src, ExpectedReleaseId: live.ReleaseID, IncludeChangedUpstream: true,
	})
	requireReused(t, err)
	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE source_run_id = $1`, src))
}

func TestStartSingleNodeRun_ReuseForAnotherNodeIsAlreadyExists(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-single"
	promoteRelease(t, runControllerDB,
		scheduledNode("mart", "rs_single_a", "dbt-model", schedule),
		scheduledNode("mart", "rs_single_b", "dbt-model", schedule))
	requestID := uuid.NewString()
	nodeRun := func(table string) *runv1.StartSingleNodeRunRequest {
		return &runv1.StartSingleNodeRunRequest{
			RequestId: requestID, ProjectName: "service-1", SchemaName: "mart", TableName: table, MetadataSource: "latest",
		}
	}

	first, err := runClient.StartSingleNodeRun(ctx, nodeRun("rs_single_a"))
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, first.GetRunId()) })
	assert.True(t, strings.HasPrefix(first.GetScheduleName(), "single-node-run-"), first.GetScheduleName())
	again, err := runClient.StartSingleNodeRun(ctx, nodeRun("rs_single_a"))
	require.NoError(t, err)
	assert.Equal(t, first.GetRunId(), again.GetRunId())
	assert.Equal(t, first.GetScheduleName(), again.GetScheduleName())

	_, err = runClient.StartSingleNodeRun(ctx, nodeRun("rs_single_b"))
	requireReused(t, err)
	assert.Equal(t, 1, commandRecords(t, requestID))
	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM tasks WHERE node_key LIKE 'mart.rs_single_%'`))
}

// A retry of a cancel by schedule name answers with the run its first call
// cancelled, and leaves the run the schedule started since then running.
func TestCancelActiveRun_ARetryAfterCronStartedTheNextRunCancelsNothingMore(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-cancel-active"
	promoteSchedules(t, runControllerDB, schedule)
	r1 := startRun(t, schedule)
	requestID := uuid.NewString()
	cancel := &runv1.CancelActiveRunRequest{RequestId: requestID, ScheduleName: schedule, CancelledBy: "bob"}

	first, err := runClient.CancelActiveRun(ctx, cancel)
	require.NoError(t, err)
	assert.Equal(t, r1, first.GetRunId())
	assert.Equal(t, "cancelling", runStatusOf(t, r1))
	endCancelled(t, r1)

	h := newBuiltHarness(runControllerDB)
	r2, outcome, err := h.fire(ctx, pkgevents.DefaultTenantID, schedule, time.Now().Truncate(time.Minute))
	require.NoError(t, err)
	require.Equal(t, svchandlers.OutcomeRunStarted, outcome)
	t.Cleanup(func() { finishRun(t, r2.String()) })

	retry, err := runClient.CancelActiveRun(ctx, cancel)
	require.NoError(t, err)
	assert.Equal(t, r1, retry.GetRunId())
	assert.Equal(t, "running", runStatusOf(t, r2.String()))
	got, err := runClient.GetRun(ctx, &runv1.GetRunRequest{RunId: r2.String()})
	require.NoError(t, err)
	assert.Nil(t, got.GetRun().GetCancelledAt())
	assert.Equal(t, 1, commandRecords(t, requestID))
}

// A cancel of a schedule with no active run stores nothing, so the same
// request id cancels the run the schedule starts later.
func TestCancelActiveRun_NoActiveRunStoresNothing(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-cancel-none"
	promoteSchedules(t, runControllerDB, schedule)
	requestID := uuid.NewString()
	cancel := &runv1.CancelActiveRunRequest{RequestId: requestID, ScheduleName: schedule}

	_, err := runClient.CancelActiveRun(ctx, cancel)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Zero(t, commandRecords(t, requestID))

	r := startRun(t, schedule)
	t.Cleanup(func() { endCancelled(t, r) })
	got, err := runClient.CancelActiveRun(ctx, cancel)
	require.NoError(t, err)
	assert.Equal(t, r, got.GetRunId())
	assert.Equal(t, 1, commandRecords(t, requestID))
}

// A cancel of a run that is cancelling or cancelled answers with the run as
// it is and writes nothing; a run that ended otherwise is FailedPrecondition.
func TestCancelRun_ACancelledRunIsReturnedAsItIs(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-cancel-run"
	promoteSchedules(t, runControllerDB, schedule)
	r := startRun(t, schedule)
	outbox := func() int {
		return countOf(t, runControllerDB, `SELECT count(*) FROM run_controller_outbox WHERE aggregate_id = $1`, r)
	}

	first, err := runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: r, CancelledBy: "bob", CancellationReason: "wrong data"})
	require.NoError(t, err)
	assert.Equal(t, r, first.GetRun().GetRunId())
	assert.Equal(t, "cancelling", first.GetRun().GetStatus())
	assert.Equal(t, "bob", first.GetRun().GetCancelledBy())
	assert.Equal(t, "wrong data", first.GetRun().GetCancellationReason())
	assert.Equal(t, schedule, first.GetRun().GetScheduleName())
	afterFirst := outbox()

	again, err := runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: r, CancelledBy: "carol"})
	require.NoError(t, err)
	assert.Equal(t, "cancelling", again.GetRun().GetStatus())
	assert.Equal(t, "bob", again.GetRun().GetCancelledBy(), "a repeated cancel changes nothing")
	assert.Equal(t, afterFirst, outbox())

	endCancelled(t, r)
	done, err := runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: r, CancelledBy: "carol"})
	require.NoError(t, err)
	assert.Equal(t, "cancelled", done.GetRun().GetStatus())
	assert.Equal(t, "bob", done.GetRun().GetCancelledBy())
	assert.Equal(t, afterFirst, outbox())

	failed := startRun(t, schedule)
	finishRun(t, failed)
	_, err = runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: failed})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	_, err = runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: uuid.NewString()})
	assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}

// PreviewRebase on RunService reports the rebase of a failed run and refuses
// an unknown source as NotFound.
func TestPreviewRebase_IsServedOnRunService(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "rs-preview"
	live := promoteSchedules(t, runControllerDB, schedule)
	src := failedSource(t, schedule)

	got, err := runClient.PreviewRebase(ctx, &runv1.PreviewRebaseRequest{SourceRunId: src})
	require.NoError(t, err)
	assert.Equal(t, live.ReleaseID, got.GetReleaseId())
	assert.Equal(t, int32(1), got.GetWillRun())
	_, err = runClient.PreviewRebase(ctx, &runv1.PreviewRebaseRequest{SourceRunId: uuid.NewString()})
	assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}

// The objects an operator acknowledges for a seed's full refresh are part of
// the request's fingerprint: the same list, in any order or spelling, replays
// the run, another list reuses the id, and a call naming none keeps the
// fingerprint every earlier call of the id had.
func TestStartSingleNodeRun_TheAcknowledgedObjectsArePartOfTheFingerprint(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	promoteRelease(t, runControllerDB, scheduledNode("raw", "rs_ack_seed", "dbt-seed", "rs-ack"))
	h := newBuiltHarness(runControllerDB)
	planner := runstart.Planner{Tasks: defaultPlanner.Tasks, Family: warehouse.SchemaBound, Engine: "postgres"}
	commands := svchandlers.NewRunCommands(h.factory, noRunMetrics{}, planner, h.logger)
	requestID := uuid.New()
	fullRefresh := func(acknowledged ...string) svchandlers.StartSingleNodeRunCommand {
		return svchandlers.StartSingleNodeRunCommand{RequestID: requestID, StartSingleNodeRunInput: svchandlers.StartSingleNodeRunInput{
			TenantID: pkgevents.DefaultTenantID, Target: run.NodeID{ProjectName: "service-1", SchemaName: "raw", TableName: "rs_ack_seed"},
			MetadataSource: run.MetadataSourceLatest, Operation: model.OperationFullRefresh, AcknowledgedDependents: acknowledged,
		}}
	}

	first, err := commands.StartSingleNodeRun(ctx, fullRefresh("bi.a", "bi.b"))
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, first.RunID.String()) })
	assert.False(t, first.Replayed)

	again, err := commands.StartSingleNodeRun(ctx, fullRefresh("bi.a", "bi.b"))
	require.NoError(t, err)
	assert.True(t, again.Replayed)
	assert.Equal(t, first.RunID, again.RunID)

	_, err = commands.StartSingleNodeRun(ctx, fullRefresh("bi.a"))
	assert.ErrorIs(t, err, commandrequest.ErrReused)
	_, err = commands.StartSingleNodeRun(ctx, fullRefresh())
	assert.ErrorIs(t, err, commandrequest.ErrReused, "naming none is another request than naming two")
	assert.Equal(t, 1, commandRecords(t, requestID.String()))

}

// An operator's full refresh of a seed whose +full_refresh: false keeps its
// table is planned, not refused: its task stores the plain seed command and
// the override of the setting, and its first dispatch carries the override.
func TestStartSingleNodeRun_AFullRefreshOfASeedThatKeepsItsTableOverridesTheSetting(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	h := newBuiltHarness(runControllerDB)
	planner := runstart.Planner{Tasks: defaultPlanner.Tasks, Family: warehouse.SchemaBound, Engine: "postgres"}
	commands := svchandlers.NewRunCommands(h.factory, noRunMetrics{}, planner, h.logger)
	const table = "rs_overridden_false_seed"
	keep := false
	falseSeed := scheduledNode("raw", table, "dbt-seed", "rs-overridden")
	falseSeed.FullRefresh = &keep
	promoteRelease(t, runControllerDB, falseSeed)

	started, err := commands.StartSingleNodeRun(ctx, svchandlers.StartSingleNodeRunCommand{RequestID: uuid.New(),
		StartSingleNodeRunInput: svchandlers.StartSingleNodeRunInput{
			TenantID: pkgevents.DefaultTenantID, Target: run.NodeID{ProjectName: "service-1", SchemaName: "raw", TableName: table},
			MetadataSource: run.MetadataSourceLatest, Operation: model.OperationFullRefresh,
		}})
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, started.RunID.String()) })

	var stored struct {
		Operation  string `db:"operation"`
		PlanReason string `db:"plan_reason"`
		Overrides  bool   `db:"overrides_full_refresh_setting"`
	}
	require.NoError(t, runControllerDB.Get(&stored,
		`SELECT operation, plan_reason, overrides_full_refresh_setting FROM tasks WHERE run_id = $1 AND node_key = $2`,
		started.RunID, "raw."+table))
	assert.Equal(t, "run", stored.Operation)
	assert.True(t, stored.Overrides)
	assert.Equal(t, "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again", stored.PlanReason)
	assert.Equal(t, 1, countOf(t, runControllerDB, `SELECT count(*) FROM run_controller_outbox
		WHERE aggregate_id = $1 AND (payload->'payload'->>'overrides_full_refresh_setting')::boolean`, started.RunID),
		"the seed's first dispatch carries the override")
}

// A single-node call the planner refuses stores no command record and no run,
// so the same request id may be sent again once the refusal no longer holds.
func TestStartSingleNodeRun_ARefusedCallStoresNothing(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	h := newBuiltHarness(runControllerDB)
	planner := runstart.Planner{Tasks: defaultPlanner.Tasks, Family: warehouse.SchemaBound, Engine: "postgres"}
	commands := svchandlers.NewRunCommands(h.factory, noRunMetrics{}, planner, h.logger)
	single := func(requestID uuid.UUID, table string, op model.Operation, acknowledged ...string) svchandlers.StartSingleNodeRunCommand {
		return svchandlers.StartSingleNodeRunCommand{RequestID: requestID, StartSingleNodeRunInput: svchandlers.StartSingleNodeRunInput{
			TenantID: pkgevents.DefaultTenantID, Target: run.NodeID{ProjectName: "service-1", SchemaName: "raw", TableName: table},
			MetadataSource: run.MetadataSourceLatest, Operation: op, AcknowledgedDependents: acknowledged,
		}}
	}
	tasksAt := func(table string) int {
		return countOf(t, runControllerDB, `SELECT count(*) FROM tasks WHERE node_key = $1`, "raw."+table)
	}

	t.Run("an acknowledgement on a view", func(t *testing.T) {
		const table = "rs_refused_view"
		promoteRelease(t, runControllerDB, scheduledNode("raw", table, "dbt-model", "rs-refused"))
		requestID := uuid.New()

		_, err := commands.StartSingleNodeRun(ctx, single(requestID, table, model.OperationFullRefresh, "bi.a"))
		require.ErrorIs(t, err, runplan.ErrAcknowledgementNotAllowed)
		assert.Zero(t, commandRecords(t, requestID.String()))
		assert.Zero(t, tasksAt(table))

		retry, err := commands.StartSingleNodeRun(ctx, single(requestID, table, model.OperationRun))
		require.NoError(t, err)
		t.Cleanup(func() { finishRun(t, retry.RunID.String()) })
		assert.Equal(t, 1, commandRecords(t, requestID.String()))
	})
}
