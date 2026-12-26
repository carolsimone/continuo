package runservice_test

import (
	"fmt"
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
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// putTimedRun stores a completed run of the schedule "daily" of tenantA that started
// hoursAgo hours before base, with tasks, and returns it.
func (s *fakeStore) putTimedRun(t *testing.T, hoursAgo int, tasks ...projection.TimedTask) projection.TimedRun {
	t.Helper()
	createdAt := base.Add(-time.Duration(hoursAgo) * time.Hour)
	r := projection.TimedRun{
		RunSummary: projection.RunSummary{
			RunID: uuid.New(), ScheduleName: "daily", Kind: run.KindCron, Status: run.RunStatusSucceeded, ReleaseID: "rel-7",
			CreatedAt: createdAt, CompletedAt: ptr(createdAt.Add(90 * time.Second)),
		},
		Tasks: tasks,
	}
	s.timedRuns.PlantRun(t, tenantA, model.OperationRun, r)
	return r
}

// timed is the task of the node sch.table of project svc, with its attempts in order.
func timed(table string, attempts ...projection.TaskAttempt) projection.TimedTask {
	task := projection.TimedTask{ProjectName: "svc", SchemaName: "sch", TableName: table, NodeType: "dbt-model"}
	for i, a := range attempts {
		a.Attempt = i
		if i > 0 && a.Telemetry != nil {
			a.Telemetry.TaskReadyAt = nil
		}
		task.Attempts = append(task.Attempts, a.Moments())
	}
	return task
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

// Each run comes with the time of every attempt of every node added up, split by the
// system that spent it: a failed attempt and the retry after it both count.
func TestGetSchedulePerformance_SplitsTheNodeTimeOfEachRunBySystem(t *testing.T) {
	store := newStore()
	store.putTimedRun(t, 1)
	failed := store.putTimedRun(t, 0,
		timed("orders",
			took{leaseWait: 10, wait: 100, kubernetesWait: 200, kubernetesStart: 1000, runtimeStart: 1500, warehouse: 4000, end: 90}.attempt("failed"),
			took{wait: 110, kubernetesWait: 300, kubernetesStart: 900, runtimeStart: 1400, warehouse: 5000, work: 600, end: 100}.attempt("succeeded"),
		),
		timed("customers", took{wait: 120, kubernetesWait: 400, kubernetesStart: 800, runtimeStart: 1300, warehouse: 2000, work: 300, end: 80}.attempt("failed")),
		timed("inherited"),
	)

	got := performanceOf(t, store, 0).GetRuns()

	require.Len(t, got, 2)
	assertProto(t, &runv1.TimedRun{
		Run: &runv1.RunSummary{
			RunId: failed.RunID.String(), ScheduleName: "daily", Status: "succeeded", Kind: "cron", ReleaseId: "rel-7",
			CreatedAt: base.UTC().Format("2006-01-02T15:04:05.000Z"), CompletedAt: base.Add(90 * time.Second).UTC().Format("2006-01-02T15:04:05.000Z"),
		},
		NodeTime: &runv1.NodeTime{
			WholeMilliseconds: 20310,
			Continuo:          spent(610), Kubernetes: spent(3600), Runtime: spent(5100), Warehouse: spent(11000),
		},
	}, got[0])
	assert.Nil(t, got[1].GetNodeTime(), "a run none of whose nodes ran has no node time")
}

// Time nobody told is kept apart: a runtime with no breakdown, the stages of unknown
// length, and a whole time that is not all of it.
func TestGetSchedulePerformance_TellsWhatNobodyKnowsOfARun(t *testing.T) {
	store := newStore()
	store.putTimedRun(t, 0,
		timed("orders", took{wait: 100, kubernetesWait: 200, kubernetesStart: 1000, runtimeStart: 1500, warehouse: 4000, work: 500, end: 90}.attempt("succeeded")),
		timed("silent", untold(6000, 700)),
	)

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
// runs in which its latest attempt succeeded, each with the times of that attempt. The
// node with the longest median comes first, the ones that never succeeded last.
func TestGetSchedulePerformance_TellsTheMediansOfEachNode(t *testing.T) {
	store := newStore()
	slow := took{90000, 90000, 90000, 90000, 90000, 90000, 90000, 90000, 990000, 9 << 30}
	store.putTimedRun(t, 0,
		timed("broken", slow.attempt("failed")),
		timed("orders", took{leaseWait: 5, wait: 100, kubernetesWait: 300, kubernetesStart: 1000, runtimeStart: 1000, warehouse: 5000, work: 400, end: 95}.attempt("succeeded")),
		timed("customers", untold(6000, 700)),
		timed("added", took{warehouse: 9000}.attempt("succeeded")),
	)
	store.putTimedRun(t, 1,
		timed("broken"),
		timed("orders", slow.attempt("failed"), took{wait: 120, kubernetesWait: 200, kubernetesStart: 1100, runtimeStart: 1200, warehouse: 7001, work: 300, end: 80}.attempt("succeeded")),
		timed("customers", took{wait: 100, kubernetesWait: 200, kubernetesStart: 800, runtimeStart: 1000, warehouse: 2000, work: 100, end: 100}.attempt("succeeded")),
	)
	store.putTimedRun(t, 2, timed("orders", slow.attempt("failed")), timed("customers", slow.attempt("stopped")))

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

// A node is told apart by its project, schema and table, and its type is the one of the
// newest run it is in. Nodes with no median are in the order of their names.
func TestGetSchedulePerformance_ListsEachNodeOnce(t *testing.T) {
	store := newStore()
	node := func(project, schema, table, nodeType string) projection.TimedTask {
		return projection.TimedTask{ProjectName: project, SchemaName: schema, TableName: table, NodeType: nodeType}
	}
	store.putTimedRun(t, 1, node("svc", "sch", "orders", "dbt-seed"), node("crm", "sch", "orders", "dbt-model"), node("svc", "raw", "orders", "dbt-model"))
	store.putTimedRun(t, 0, node("svc", "sch", "orders", "python-node"), node("svc", "sch", "customers", "dbt-model"))

	var got []string
	for _, n := range performanceOf(t, store, 0).GetNodes() {
		got = append(got, fmt.Sprintf("%s %s.%s %s", n.GetProjectName(), n.GetSchemaName(), n.GetTableName(), n.GetNodeType()))
	}

	assert.Equal(t, []string{"crm sch.orders dbt-model", "svc raw.orders dbt-model", "svc sch.customers dbt-model", "svc sch.orders python-node"}, got)
}

// A request asks for the newest runs up to 30, and for 14 when it names no count. The
// medians are of these runs alone: the newest run took 1 s, the one before it 2 s, and
// so on.
func TestGetSchedulePerformance_ReadsAsManyRunsAsAskedFor(t *testing.T) {
	store := newStore()
	var ids []string
	for i := range 35 {
		ids = append(ids, store.putTimedRun(t, i, timed("orders", took{warehouse: 1000 * (i + 1)}.attempt("succeeded"))).RunID.String())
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
	store.putTimedRun(t, 0, timed("orders", took{warehouse: 1000}.attempt("succeeded")))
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
