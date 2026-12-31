package runservice_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// dailyRun is a completed cron run of the schedule "daily" that was created ms
// milliseconds after base, with tasks. It failed when a task of it did not succeed.
func dailyRun(ms int, tasks ...repositorytest.PlantedTask) repositorytest.PlantedRun {
	createdAt := base.Add(millis(ms))
	r := repositorytest.PlantedRun{
		RunSummary: projection.RunSummary{
			RunID: uuid.New(), ScheduleName: "daily", Kind: run.KindCron, Status: run.RunStatusSucceeded, ReleaseID: "rel-7",
			CreatedAt: createdAt, CompletedAt: ptr(createdAt.Add(90 * time.Second)),
		},
		Operation: model.OperationRun, Tasks: tasks,
	}
	if slices.ContainsFunc(tasks, func(t repositorytest.PlantedTask) bool { return t.Status != run.TaskStatusSucceeded }) {
		r.Status = run.RunStatusFailed
	}
	return r
}

// continues is r as the run of the given kind that came from source.
func continues(source repositorytest.PlantedRun, kind run.Kind, r repositorytest.PlantedRun) repositorytest.PlantedRun {
	r.Kind, r.SourceRunID = kind, source.RunID
	return r
}

func (s *fakeStore) putTimedRuns(t *testing.T, runs ...repositorytest.PlantedRun) {
	t.Helper()
	for _, r := range runs {
		s.timedRuns.PlantRun(t, tenantA, r)
	}
}

const anHour = 3_600_000

// timed is the task of the node sch.table of project svc, a node of the schedule daily,
// with its attempts in order. A task with no attempt inherited its node's success.
func timed(table string, attempts ...projection.TaskAttempt) repositorytest.PlantedTask {
	task := repositorytest.PlantedTask{
		TimedTask: projection.TimedTask{ProjectName: "svc", SchemaName: "sch", TableName: table, NodeType: "dbt-model"},
		Status:    run.TaskStatusSucceeded, Schedule: "daily",
	}
	for i, a := range attempts {
		a.Attempt = i
		if i > 0 && a.Telemetry != nil {
			a.Telemetry.TaskReadyAt = nil
		}
		task.Attempts = append(task.Attempts, a.Moments())
		task.Status = run.TaskStatusSucceeded
		if a.Status != string(run.AttemptSucceeded) {
			task.Status = run.TaskStatusFailed
		}
	}
	return task
}

// outside is the task of a view that no schedule has, which a run of daily builds again.
func outside(table string, attempts ...projection.TaskAttempt) repositorytest.PlantedTask {
	task := timed(table, attempts...)
	task.Schedule = ""
	return task
}

// between is an attempt that ended with status, dispatched at the first and with its end
// recorded at the second of two moments, in milliseconds after base.
func between(dispatched, ended int, status string) projection.TaskAttempt {
	return projection.TaskAttempt{Status: status, DispatchedAt: base.Add(millis(dispatched)), EndRecordedAt: ptr(base.Add(millis(ended)))}
}

// untold is a succeeded attempt that keeps no node telemetry: Kubernetes told that its
// main container ran for runtimeMs, and run-controller recorded its end endMs later.
func untold(runtimeMs, endMs int) projection.TaskAttempt {
	started := base.Add(4 * time.Second)
	finished := started.Add(millis(runtimeMs))
	return projection.TaskAttempt{
		Status: "succeeded", DispatchedAt: base, StartedAt: &started, FinishedAt: &finished, EndRecordedAt: ptr(finished.Add(millis(endMs))),
	}
}

func performanceOf(t *testing.T, store *fakeStore, runs int32) *runv1.GetSchedulePerformanceResponse {
	t.Helper()
	resp, err := newServer(store).GetSchedulePerformance(ctxOf(tenantA), &runv1.GetSchedulePerformanceRequest{ScheduleName: "daily", Runs: runs})
	require.NoError(t, err)
	return resp
}

func assertProto(t *testing.T, want, got proto.Message) {
	t.Helper()
	assert.True(t, proto.Equal(want, got), "want:\n%s\ngot:\n%s", prototext.Format(want), prototext.Format(got))
}

func spent(ms int64) *runv1.SystemTime { return &runv1.SystemTime{Milliseconds: &ms} }

func summary(r repositorytest.PlantedRun) *runv1.RunSummary {
	const layout = "2006-01-02T15:04:05.000Z"
	return &runv1.RunSummary{
		RunId: r.RunID.String(), ScheduleName: "daily", Status: string(r.Status), Kind: string(r.Kind), ReleaseId: "rel-7",
		CreatedAt: r.CreatedAt.UTC().Format(layout), CompletedAt: r.CompletedAt.UTC().Format(layout),
	}
}

// Each run comes with the time of every attempt of every node added up, split by the
// system that spent it: a failed attempt and the retry after it both count.
func TestGetSchedulePerformance_SplitsTheNodeTimeOfEachRunBySystem(t *testing.T) {
	store := newStore()
	newest := dailyRun(0,
		timed("orders",
			took{leaseWait: 10, wait: 100, kubernetesWait: 200, kubernetesStart: 1000, runtimeStart: 1500, warehouse: 4000, end: 90}.attempt("failed"),
			took{wait: 110, kubernetesWait: 300, kubernetesStart: 900, runtimeStart: 1400, warehouse: 5000, work: 600, end: 100}.attempt("succeeded"),
		),
		timed("customers", took{wait: 120, kubernetesWait: 400, kubernetesStart: 800, runtimeStart: 1300, warehouse: 2000, work: 300, end: 80}.attempt("succeeded")),
		timed("inherited"),
	)
	store.putTimedRuns(t, newest, dailyRun(-anHour, timed("inherited")))

	got := performanceOf(t, store, 0).GetRuns()

	require.Len(t, got, 2)
	assertProto(t, &runv1.TimedRun{
		Run: summary(newest),
		NodeTime: &runv1.NodeTime{
			WholeMilliseconds: 20310,
			Continuo:          spent(610), Kubernetes: spent(3600), Runtime: spent(5100), Warehouse: spent(11000),
		},
		LengthMilliseconds: ptr(int64(8410)),
	}, got[0])
	assert.Nil(t, got[1].GetNodeTime(), "a run none of whose nodes ran has no node time")
	assert.Zero(t, got[1].GetLengthMilliseconds())
}

// A failed run and the reruns that took the schedule to its end are told as one: their
// node times and their lengths are added up, and the time between two runs is not.
func TestGetSchedulePerformance_AddsUpTheRunsThatTookTheScheduleToItsEnd(t *testing.T) {
	store := newStore()
	first := dailyRun(0, timed("customers", between(0, 40_000, "succeeded")), timed("orders", between(40_000, 60_000, "failed")))
	second := continues(first, run.KindRebase, dailyRun(anHour, timed("customers"), timed("orders", between(anHour+5_000, anHour+120_000, "failed"))))
	third := continues(second, run.KindRerun, dailyRun(5*anHour, timed("customers"), timed("orders", between(5*anHour, 5*anHour+180_000, "succeeded"))))
	store.putTimedRuns(t, first, second, third)

	got := performanceOf(t, store, 0)

	require.Len(t, got.GetRuns(), 1)
	bar := got.GetRuns()[0]
	assertProto(t, summary(third), bar.GetRun())
	require.Len(t, bar.GetEarlierRuns(), 2)
	assertProto(t, summary(first), bar.GetEarlierRuns()[0])
	assertProto(t, summary(second), bar.GetEarlierRuns()[1])
	assert.Equal(t, int64(40_000+20_000+115_000+180_000), bar.GetNodeTime().GetWholeMilliseconds())
	assert.Equal(t, int64(60_000+120_000+180_000), bar.GetLengthMilliseconds())
}

// A view outside the schedule that a run builds again counts nowhere: not in the node
// time, not among the nodes, and not in the length when it is the last to end. A node of
// the schedule that waits for the view makes the run longer, as it does the schedule.
func TestGetSchedulePerformance_LeavesOutAViewOutsideTheSchedule(t *testing.T) {
	for name, tc := range map[string]struct {
		tasks         []repositorytest.PlantedTask
		whole, length int64
	}{
		"which ends after the last node of the schedule": {[]repositorytest.PlantedTask{
			timed("orders", between(1_000, 31_000, "succeeded")), outside("outside", between(31_000, 39_000, "succeeded")),
		}, 30_000, 31_000},
		"which fails": {[]repositorytest.PlantedTask{
			timed("orders", between(1_000, 31_000, "succeeded")), outside("outside", between(31_000, 39_000, "failed")),
		}, 30_000, 31_000},
		"which a node of the schedule waits for": {[]repositorytest.PlantedTask{
			timed("orders", between(1_000, 31_000, "succeeded")), outside("outside", between(31_000, 39_000, "succeeded")),
			timed("report", between(39_000, 49_000, "succeeded")),
		}, 40_000, 49_000},
	} {
		t.Run(name, func(t *testing.T) {
			store := newStore()
			store.putTimedRuns(t, dailyRun(0, tc.tasks...))

			got := performanceOf(t, store, 0)

			require.Len(t, got.GetRuns(), 1)
			assert.Equal(t, tc.whole, got.GetRuns()[0].GetNodeTime().GetWholeMilliseconds())
			assert.Equal(t, tc.length, got.GetRuns()[0].GetLengthMilliseconds())
			for _, n := range got.GetNodes() {
				assert.NotEqual(t, "outside", n.GetTableName())
			}
		})
	}
}

// Time nobody told is kept apart: a runtime with no breakdown, the stages of unknown
// length, and a whole time that is not all of it.
func TestGetSchedulePerformance_TellsWhatNobodyKnowsOfARun(t *testing.T) {
	store := newStore()
	store.putTimedRuns(t, dailyRun(0,
		timed("orders", took{wait: 100, kubernetesWait: 200, kubernetesStart: 1000, runtimeStart: 1500, warehouse: 4000, work: 500, end: 90}.attempt("succeeded")),
		timed("silent", untold(6000, 700)),
	))

	got := performanceOf(t, store, 0).GetRuns()

	require.Len(t, got, 1)
	assertProto(t, &runv1.NodeTime{
		WholeMilliseconds:       18090,
		Continuo:                &runv1.SystemTime{Milliseconds: ptr(int64(890)), Unknown: true},
		Kubernetes:              &runv1.SystemTime{Milliseconds: ptr(int64(1200)), Unknown: true},
		Runtime:                 spent(2000),
		Warehouse:               spent(4000),
		NoBreakdownMilliseconds: ptr(int64(6000)),
		UnknownMilliseconds:     4000,
		WholeIncomplete:         true,
	}, got[0].GetNodeTime())
}

// Each node has the median of its whole time and of the time of each system, over the
// times the schedule got to its end in which it succeeded, each with the times of the
// attempt that did. The node with the longest median comes first, the ones that never
// succeeded last.
func TestGetSchedulePerformance_TellsTheMediansOfEachNode(t *testing.T) {
	store := newStore()
	slow := took{90000, 90000, 90000, 90000, 90000, 90000, 90000, 90000, 990000, 9 << 30}
	failed := dailyRun(-2*anHour,
		timed("broken", slow.attempt("failed")),
		timed("orders", slow.attempt("failed")),
		timed("customers", took{wait: 100, kubernetesWait: 200, kubernetesStart: 800, runtimeStart: 1000, warehouse: 2000, work: 100, end: 100}.attempt("succeeded")),
	)
	store.putTimedRuns(t, failed,
		// The rebase runs on a release whose schedule has no broken any more.
		continues(failed, run.KindRebase, dailyRun(-anHour,
			timed("orders", slow.attempt("failed"), took{wait: 120, kubernetesWait: 200, kubernetesStart: 1100, runtimeStart: 1200, warehouse: 7001, work: 300, end: 80}.attempt("succeeded")),
			timed("customers"),
		)),
		dailyRun(0,
			timed("orders", took{leaseWait: 5, wait: 100, kubernetesWait: 300, kubernetesStart: 1000, runtimeStart: 1000, warehouse: 5000, work: 400, end: 95}.attempt("succeeded")),
			timed("customers", untold(6000, 700)),
			timed("added", took{warehouse: 9000}.attempt("succeeded")),
		),
		// Nobody finished this one, so no node has a time of it.
		dailyRun(anHour, timed("orders", slow.attempt("succeeded")), timed("customers", slow.attempt("stopped"))),
	)

	got := performanceOf(t, store, 0).GetNodes()

	node := func(table string, m *runv1.NodeSystemMedians) *runv1.NodeSystemMedians {
		m.ProjectName, m.SchemaName, m.TableName, m.NodeType = "svc", "sch", table, "dbt-model"
		return m
	}
	want := []*runv1.NodeSystemMedians{
		node("added", &runv1.NodeSystemMedians{
			Runs: 1, WholeMilliseconds: median(9000, 1), ContinuoMilliseconds: median(0, 1), KubernetesMilliseconds: median(0, 1),
			RuntimeMilliseconds: median(0, 1), WarehouseMilliseconds: median(9000, 1),
		}),
		node("orders", &runv1.NodeSystemMedians{
			Runs: 2, WholeMilliseconds: median(8951, 2), ContinuoMilliseconds: median(200, 2), KubernetesMilliseconds: median(1300, 2),
			RuntimeMilliseconds: median(1450, 2), WarehouseMilliseconds: median(6001, 2),
		}),
		node("customers", &runv1.NodeSystemMedians{
			Runs: 2, WholeMilliseconds: median(4300, 1), ContinuoMilliseconds: median(200, 1), KubernetesMilliseconds: median(1000, 1),
			RuntimeMilliseconds: median(1100, 1), WarehouseMilliseconds: median(2000, 1), NoBreakdownMilliseconds: median(6000, 1),
		}),
		node("broken", &runv1.NodeSystemMedians{}),
	}
	require.Len(t, got, len(want))
	for i := range want {
		assertProto(t, want[i], got[i])
	}
}

// A node has at most one time for each time the schedule got to its end: the one of the
// newest attempt that succeeded in it, however often a rebase executed the node again.
func TestGetSchedulePerformance_TakesOneTimeOfANodePerEnd(t *testing.T) {
	store := newStore()
	ran := func(seconds int, status string) projection.TaskAttempt {
		return took{warehouse: seconds * 1000}.attempt(status)
	}
	first := dailyRun(0, timed("again", ran(9, "succeeded")), timed("orders", ran(8, "failed")))
	store.putTimedRuns(t, first,
		continues(first, run.KindRebase, dailyRun(anHour, timed("again", ran(3, "succeeded")), timed("orders", ran(2, "succeeded")))))

	got := performanceOf(t, store, 0)

	require.Len(t, got.GetNodes(), 2)
	for i, want := range []struct {
		table string
		took  int64
	}{{"again", 3000}, {"orders", 2000}} {
		node := got.GetNodes()[i]
		assert.Equal(t, want.table, node.GetTableName())
		assert.Equal(t, int32(1), node.GetRuns(), want.table)
		assertProto(t, median(want.took, 1), node.GetWholeMilliseconds())
	}
	assert.Equal(t, int64(9000+8000+3000+2000), got.GetRuns()[0].GetNodeTime().GetWholeMilliseconds(), "every attempt is in the node time")
}

// A node is told apart by its project, schema and table, and its type is the one of the
// newest run it is in. Nodes with no median are in the order of their names.
func TestGetSchedulePerformance_ListsEachNodeOnce(t *testing.T) {
	store := newStore()
	node := func(project, schema, table, nodeType string) repositorytest.PlantedTask {
		task := timed(table)
		task.ProjectName, task.SchemaName, task.NodeType = project, schema, nodeType
		return task
	}
	store.putTimedRuns(t,
		dailyRun(-anHour, node("svc", "sch", "orders", "dbt-seed"), node("crm", "sch", "orders", "dbt-model"), node("svc", "raw", "orders", "dbt-model")),
		dailyRun(0, node("svc", "sch", "orders", "python-node"), node("svc", "sch", "customers", "dbt-model")),
	)

	var got []string
	for _, n := range performanceOf(t, store, 0).GetNodes() {
		got = append(got, fmt.Sprintf("%s %s.%s %s", n.GetProjectName(), n.GetSchemaName(), n.GetTableName(), n.GetNodeType()))
	}

	assert.Equal(t, []string{"crm sch.orders dbt-model", "svc raw.orders dbt-model", "svc sch.customers dbt-model", "svc sch.orders python-node"}, got)
}

// A rebase can finish an old failed run after a newer run. The newest run that has a task of
// a node is then not of the newest entry: here the rebase no longer has the node.
func TestGetSchedulePerformance_TellsTheTypeOfANodeInTheNewestRunThatHasIt(t *testing.T) {
	store := newStore()
	const failed, newer, rebased = 0, anHour, 2 * anHour
	ok := func(at int) projection.TaskAttempt { return between(at, at+1000, "succeeded") }
	python := timed("orders", ok(newer))
	python.NodeType = "python-csv"
	source := dailyRun(failed, timed("orders", ok(failed)), timed("customers", between(failed, failed+1000, "failed")))
	store.putTimedRuns(t, source,
		dailyRun(newer, python, timed("customers", ok(newer))),
		continues(source, run.KindRebase, dailyRun(rebased, timed("customers", ok(rebased)))))

	got := map[string]string{}
	for _, n := range performanceOf(t, store, 0).GetNodes() {
		got[n.GetTableName()] = n.GetNodeType()
	}
	assert.Equal(t, map[string]string{"orders": "python-csv", "customers": "dbt-model"}, got)
}

// A request asks for the newest runs up to 30, and for 14 when it names no count. The
// medians are of these runs alone: the newest run took 1 s, the one before it 2 s, and
// so on.
func TestGetSchedulePerformance_ReadsAsManyRunsAsAskedFor(t *testing.T) {
	store := newStore()
	var ids []string
	for i := range 35 {
		r := dailyRun(-i*anHour, timed("orders", took{warehouse: 1000 * (i + 1)}.attempt("succeeded")))
		store.putTimedRuns(t, r)
		ids = append(ids, r.RunID.String())
	}

	for _, tc := range []struct {
		asked, want int32
		median      int64
	}{{-1, 14, 7500}, {0, 14, 7500}, {1, 1, 1000}, {7, 7, 4000}, {14, 14, 7500}, {30, 30, 15500}, {31, 30, 15500}} {
		got := performanceOf(t, store, tc.asked)

		var read []string
		for _, r := range got.GetRuns() {
			read = append(read, r.GetRun().GetRunId())
		}
		assert.Equal(t, ids[:tc.want], read, "runs %d", tc.asked)
		require.Len(t, got.GetNodes(), 1)
		assertProto(t, median(tc.median, tc.want), got.GetNodes()[0].GetWholeMilliseconds())
	}
}

func TestGetSchedulePerformance_RefusesARequestItCannotAnswer(t *testing.T) {
	store := newStore()
	store.putTimedRuns(t, dailyRun(0, timed("orders", took{warehouse: 1000}.attempt("succeeded"))))
	server := newServer(store)
	request := &runv1.GetSchedulePerformanceRequest{ScheduleName: "daily"}

	_, err := server.GetSchedulePerformance(ctxOf(tenantA), &runv1.GetSchedulePerformanceRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "no schedule_name")
	_, err = server.GetSchedulePerformance(t.Context(), request)
	assert.Equal(t, codes.Internal, status.Code(err), "no tenant")

	resp, err := server.GetSchedulePerformance(ctxOf(tenantB), request)
	require.NoError(t, err)
	assertProto(t, &runv1.GetSchedulePerformanceResponse{}, resp)

	store.failWith = errBoom
	_, err = server.GetSchedulePerformance(ctxOf(tenantA), request)
	assert.Equal(t, codes.Internal, status.Code(err), "a failed read")
}
