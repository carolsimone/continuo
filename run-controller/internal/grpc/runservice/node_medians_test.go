package runservice_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// took is how long each stage of an attempt lasted, in milliseconds, and what its
// main container used.
type took struct {
	leaseWait, wait, kubernetesWait, kubernetesStart int
	runtimeStart, warehouse, work, end               int
	cpuMs                                            int
	memoryBytes                                      int64
}

// attempt is a first attempt that ended with status, whose stages took what t says
// and whose telemetry tells all of it.
func (t took) attempt(status string) projection.TaskAttempt {
	at := base
	after := func(ms int) *time.Time {
		at = at.Add(millis(ms))
		return ptr(at)
	}
	a := projection.TaskAttempt{Status: status, Telemetry: &run.AttemptTelemetry{TaskReadyAt: after(0)}}
	a.DispatchedAt = *after(t.leaseWait)
	a.Telemetry.JobCreatedAt = after(t.wait)
	a.Telemetry.PodHasMachineAt = after(t.kubernetesWait)
	a.Telemetry.MainContainerStartedAt = after(t.kubernetesStart)
	a.Telemetry.RuntimeExitedAt = after(t.runtimeStart + t.warehouse + t.work)
	a.EndRecordedAt = after(t.end)
	a.Telemetry.Measured = model.NodeTelemetry{
		CPUTime: ptr(millis(t.cpuMs)), MemoryPeakBytes: ptr(t.memoryBytes),
		RuntimeStart: ptr(millis(t.runtimeStart)), WarehouseTime: ptr(millis(t.warehouse)), RuntimeWork: ptr(millis(t.work)),
	}
	return a
}

func millis(ms int) time.Duration { return time.Duration(ms) * time.Millisecond }

// putHistory gives the store's node one task per entry of latest, newest first,
// each with the attempts of the entry.
func (s *fakeStore) putHistory(tasks ...[]projection.TaskAttempt) {
	s.nodeTasks = nil
	for i, attempts := range tasks {
		id := uuid.New()
		for n := range attempts {
			attempts[n].TaskID, attempts[n].Attempt = id, n
		}
		s.nodeTasks = append(s.nodeTasks, &projection.NodeRun{
			ScheduleID: uuid.New(), TaskID: id, CreatedAt: base.Add(-time.Duration(i) * time.Hour), Attempts: attempts,
		})
	}
}

func only(a projection.TaskAttempt) []projection.TaskAttempt { return []projection.TaskAttempt{a} }

// mediansOf reads the store's node with limit and returns its medians.
func mediansOf(t *testing.T, store *fakeStore, limit int32) *runv1.NodeMedians {
	t.Helper()
	resp, err := newServer(store).ListNodeTasks(ctxOf(tenantA), &runv1.ListNodeTasksRequest{
		ProjectName: "svc", SchemaName: "sch", TableName: "orders", Limit: limit,
	})
	require.NoError(t, err)
	return resp.GetMedians()
}

func assertMedians(t *testing.T, want, got *runv1.NodeMedians) {
	t.Helper()
	assert.True(t, proto.Equal(want, got), "want:\n%s\ngot:\n%s", prototext.Format(want), prototext.Format(got))
}

func median(value int64, runs int32) *runv1.Median { return &runv1.Median{Value: value, Runs: runs} }

func stageMedian(stage string, value int64, runs int32) *runv1.StageMedian {
	return &runv1.StageMedian{Stage: stage, Milliseconds: median(value, runs)}
}

// A node's history comes with the median of each stage, of the whole time, of the
// CPU time and of the memory peak over its succeeded runs. Each number has a median
// of its own, whichever run it is from; a run that failed, one that was stopped, one
// still going on and one that inherited the node's success take no place in any.
func TestListNodeTasks_TellsTheMediansOfTheSucceededRuns(t *testing.T) {
	store := newStore()
	store.now = base.Add(time.Hour)
	slow := took{90000, 90000, 90000, 90000, 90000, 90000, 90000, 90000, 990000, 9 << 30}
	store.putHistory(
		only(slow.attempt("running")),
		only(took{0, 120, 400, 2000, 1800, 9000, 800, 350, 4000, 300}.attempt("succeeded")),
		only(slow.attempt("failed")),
		only(slow.attempt("cancelled")),
		nil,
		only(took{70, 100, 500, 2600, 1500, 9900, 700, 300, 6400, 100}.attempt("succeeded")),
		only(took{10, 150, 450, 2100, 1900, 2400, 750, 310, 5200, 200}.attempt("succeeded")),
	)

	assertMedians(t, &runv1.NodeMedians{
		Runs: 3,
		Stages: []*runv1.StageMedian{
			stageMedian("continuo_lease_wait", 10, 3),
			stageMedian("continuo_wait", 120, 3),
			stageMedian("kubernetes_wait", 450, 3),
			stageMedian("kubernetes_start", 2100, 3),
			stageMedian("runtime_start", 1800, 3),
			stageMedian("warehouse_time", 9000, 3),
			stageMedian("runtime_work", 750, 3),
			stageMedian("continuo_end", 310, 3),
		},
		WholeMilliseconds:   median(14470, 3), // of 14,470, 15,670 and 8,070
		CpuTimeMilliseconds: median(5200, 3),
		MemoryPeakBytes:     median(200, 3),
	}, mediansOf(t, store, 0))
}

// The medians are of the newest 10 succeeded runs: an older one takes no place,
// however many runs that did not succeed lie between.
func TestListNodeTasks_TakesTheMediansOverTheNewestTenSucceededRuns(t *testing.T) {
	store := newStore()
	var tasks [][]projection.TaskAttempt
	for i := range 12 {
		status := "succeeded"
		if i == 0 {
			status = "failed"
		}
		// The newest ten succeeded runs have 2, 4, ... 20 ms of warehouse time. The
		// eleventh, with 1,000 ms, would move their median from 11 to 12.
		warehouse := 2 * i
		if i > 10 {
			warehouse = 1000
		}
		tasks = append(tasks, only(took{warehouse: warehouse}.attempt(status)))
	}
	store.putHistory(tasks...)

	got := mediansOf(t, store, 0)

	assert.Equal(t, int32(10), got.GetRuns())
	require.Len(t, got.GetStages(), 8)
	assert.True(t, proto.Equal(stageMedian("warehouse_time", 11, 10), got.GetStages()[5]), "got %v", got.GetStages()[5])
}

// The median of an even count of runs is the mean of the middle two, rounded half
// up to a whole millisecond or byte.
func TestListNodeTasks_RoundsTheMedianOfAnEvenCountHalfUp(t *testing.T) {
	store := newStore()
	store.putHistory(
		only(took{warehouse: 1001, cpuMs: 10, memoryBytes: 419430401}.attempt("succeeded")),
		only(took{warehouse: 1000, cpuMs: 14, memoryBytes: 419430400}.attempt("succeeded")),
	)

	got := mediansOf(t, store, 0)

	assert.True(t, proto.Equal(stageMedian("warehouse_time", 1001, 2), got.GetStages()[5]), "got %v", got.GetStages()[5])
	assert.True(t, proto.Equal(median(12, 2), got.GetCpuTimeMilliseconds()), "got %v", got.GetCpuTimeMilliseconds())
	assert.True(t, proto.Equal(median(419430401, 2), got.GetMemoryPeakBytes()), "got %v", got.GetMemoryPeakBytes())
}

// A number a succeeded run does not have takes no place in its median, and the
// median says how many runs it is of. The three runs here are a full one; one
// whose second attempt succeeded, so it has no continuo lease wait, and nobody measured
// what it used; and one that keeps no node telemetry, so nobody told its continuo
// lease wait and its whole time is not known.
func TestListNodeTasks_ANumberARunDoesNotHaveTakesNoPlaceInItsMedian(t *testing.T) {
	store := newStore()
	second := took{wait: 200, kubernetesWait: 300, kubernetesStart: 1000, runtimeStart: 1000, warehouse: 4000, work: 500, end: 100}.attempt("succeeded")
	second.Telemetry.TaskReadyAt = nil
	second.Telemetry.Measured.CPUTime, second.Telemetry.Measured.MemoryPeakBytes = nil, nil
	silent := projection.TaskAttempt{
		Status: "succeeded", DispatchedAt: base, StartedAt: ptr(base.Add(4 * time.Second)), FinishedAt: ptr(base.Add(10 * time.Second)),
		EndRecordedAt: ptr(base.Add(10*time.Second + 700*time.Millisecond)),
	}
	store.putHistory(
		only(took{50, 100, 500, 2000, 2000, 6000, 700, 300, 5000, 400}.attempt("succeeded")),
		[]projection.TaskAttempt{took{90000, 90000, 90000, 90000, 90000, 90000, 90000, 90000, 990000, 9 << 30}.attempt("failed"), second},
		only(silent),
	)

	assertMedians(t, &runv1.NodeMedians{
		Runs: 3,
		Stages: []*runv1.StageMedian{
			stageMedian("continuo_lease_wait", 50, 1),
			stageMedian("continuo_wait", 150, 2),
			stageMedian("kubernetes_wait", 400, 2),
			stageMedian("kubernetes_start", 1500, 2),
			stageMedian("runtime_start", 1500, 2),
			stageMedian("warehouse_time", 5000, 2),
			stageMedian("runtime_work", 600, 2),
			stageMedian("runtime", 6000, 1),
			stageMedian("continuo_end", 300, 3),
		},
		WholeMilliseconds:   median(9375, 2), // of 11,650 and 7,100
		CpuTimeMilliseconds: median(5000, 1),
		MemoryPeakBytes:     median(400, 1),
	}, mediansOf(t, store, 0))
}

// A succeeded attempt whose end nobody recorded has no whole time.
func TestListNodeTasks_AnUnrecordedEndLeavesTheWholeTimeOut(t *testing.T) {
	store := newStore()
	a := took{warehouse: 1000}.attempt("succeeded")
	a.EndRecordedAt = nil
	store.putHistory(only(a))

	got := mediansOf(t, store, 0)

	assert.Equal(t, int32(1), got.GetRuns())
	assert.Nil(t, got.GetWholeMilliseconds())
}

// A node none of whose runs succeeded has no median, only that it is of 0 runs;
// one of its tasks was never dispatched and has no attempt.
func TestListNodeTasks_HasNoMedianWithoutASucceededRun(t *testing.T) {
	store := newStore()
	store.putHistory(nil, only(took{warehouse: 1000}.attempt("failed")))

	got := mediansOf(t, store, 0)

	require.NotNil(t, got)
	assertMedians(t, &runv1.NodeMedians{}, got)
}

// The limit of a request cuts its tasks, never its medians: they are the same for
// a page of one task as for the whole history. A limit out of range asks for all.
func TestListNodeTasks_TheLimitDoesNotChangeTheMedians(t *testing.T) {
	store := newStore()
	store.putHistory(
		only(took{warehouse: 3000}.attempt("failed")),
		only(took{warehouse: 1000}.attempt("succeeded")),
		only(took{warehouse: 2000}.attempt("succeeded")),
	)
	whole := mediansOf(t, store, 0)
	require.Equal(t, int32(2), whole.GetRuns())

	for limit, tasks := range map[int32]int{0: 3, 1: 1, 2: 2, 3: 3, 50: 3, 51: 3, -1: 3} {
		resp, err := newServer(store).ListNodeTasks(ctxOf(tenantA), &runv1.ListNodeTasksRequest{
			ProjectName: "svc", SchemaName: "sch", TableName: "orders", Limit: limit,
		})
		require.NoError(t, err)
		require.Len(t, resp.GetTasks(), tasks, "limit %d", limit)
		assert.Equal(t, store.nodeTasks[0].TaskID.String(), resp.GetTasks()[0].GetTaskId(), "limit %d", limit)
		assertMedians(t, whole, resp.GetMedians())
	}
}
