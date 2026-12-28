package telemetryport_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/livenumbers"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

// The main container of these tests' pod started at podStarted by the clock of
// its machine, which is 40 seconds behind the worker's. The worker's is 3 seconds
// ahead of continuo's server time.
var (
	podStarted    = time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)
	onWorker      = 40 * time.Second
	podStartedOn  = podStarted.Add(onWorker)
	podStartedOnC = podStarted.Add(onWorker - 3*time.Second)
)

func nanosOf(at time.Time) uint64 { return uint64(at.UnixNano()) } //nolint:gosec // G115: a time of this century

// ran is the runtime span of a dbt node whose main container runs for that long,
// and whose code started after a second and a half.
func ran(long time.Duration, more ...*commonpb.KeyValue) *tracepb.Span {
	return &tracepb.Span{Name: nodetelemetry.SpanRuntime, SpanId: []byte("runtime!"),
		StartTimeUnixNano: nanosOf(podStarted), EndTimeUnixNano: nanosOf(podStarted.Add(long)),
		Attributes: append(more, text(nodetelemetry.AttrNodeRuntime, "dbt"), double(nodetelemetry.AttrMachineClockOffset, onWorker.Seconds()),
			double(nodetelemetry.AttrRuntimeStartTime, 1.25), double(nodetelemetry.AttrWarehouseTime, 0.5), double(nodetelemetry.AttrRuntimeWorkTime, 0.25)),
		Events: []*tracepb.Span_Event{{Name: nodetelemetry.EventNodeCodeStart, TimeUnixNano: nanosOf(podStarted.Add(1500 * time.Millisecond))},
			{Name: nodetelemetry.EventQueryTotals, Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "INSERT"), whole(nodetelemetry.AttrQueryCount, 1),
				double(nodetelemetry.AttrQueryTime, 0.5), whole(nodetelemetry.AttrQueryRows, 7)}}}}
}

// inserted is the span of the node's one query, sent after a second and a half.
func inserted() *tracepb.Span {
	sent := podStarted.Add(1500 * time.Millisecond)
	return &tracepb.Span{Name: "INSERT analytics.orders", SpanId: []byte("insert!!"), StartTimeUnixNano: nanosOf(sent), EndTimeUnixNano: nanosOf(sent.Add(500 * time.Millisecond)),
		Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "INSERT"), text(nodetelemetry.AttrDBCollectionName, "analytics.orders"),
			whole(nodetelemetry.AttrDBResponseReturnedRows, 7), whole(nodetelemetry.AttrQueryPosition, 1)}}
}

// spent is a metrics request of a container that ran for that long, and used the
// CPU half of the time.
func spent(long time.Duration, peak int64) *metricspb.MetricsData {
	at := nanosOf(podStarted.Add(long))
	return measured(
		&metricspb.Metric{Name: nodetelemetry.MetricMemoryPeak, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: at, Value: &metricspb.NumberDataPoint_AsInt{AsInt: peak}}}}}},
		&metricspb.Metric{Name: nodetelemetry.MetricContainerCPUTime, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: at, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: long.Seconds() / 2}}}}}})
}

// sendsAs posts message to path with the token of the pod. Like the helpers it
// calls, it reports with assert, since tests call it in goroutines.
func (r *rig) sendsAs(t *testing.T, pod, path string, message proto.Message) answer {
	t.Helper()
	body, err := proto.Marshal(message)
	assert.NoError(t, err)
	return r.send(t, path, "Bearer "+r.cluster.sign(t, tokenOf(pod)), body)
}

// sends makes one send of the pod job-1-x: its metrics, then its traces.
func (r *rig) sends(t *testing.T, metrics *metricspb.MetricsData, traces *tracepb.TracesData) {
	t.Helper()
	for _, a := range []answer{r.sendsAs(t, "job-1-x", nodetelemetry.PortMetricsPath, metrics), r.sendsAs(t, "job-1-x", nodetelemetry.PortTracesPath, traces)} {
		require.Equal(t, http.StatusOK, a.status, a.body)
	}
}

// runOwner lets the worker act on what it follows until the test ends, and hand each
// attempt's live numbers to live, when it is not nil.
func (r *rig) runOwner(t *testing.T, live ports.LiveNumbers) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { defer close(ended); r.owner.Run(ctx, nil, nil, nil, live) }()
	t.Cleanup(func() { cancel(); within(t, ended, "the owner never ended") })
}

// tells waits until the worker tells execution-controller something that is it.
func (r *rig) tells(t *testing.T, is func(protocol.Outgoing) bool) protocol.Outgoing {
	t.Helper()
	for deadline := time.After(wait); ; {
		select {
		case told := <-r.owner.Out():
			if is(told) {
				return told
			}
		case <-deadline:
			t.Fatal("the worker did not tell it")
		}
	}
}

// restarts puts a new worker in the place of the one that ran, which finds the
// attempts of the cluster's Jobs again.
func (r *rig) restarts(t *testing.T) {
	t.Helper()
	api, err := kubernetes.NewForConfig(&rest.Config{Host: r.cluster.URL})
	require.NoError(t, err)
	r.metrics = pkgmetrics.New("worker")
	r.serve(t, telemetrysends.Config{}, api, r.jobs())
	r.follow(t)
}

// ends lets the main container of job-1's pod end with the exit code, and the pod
// and its Job with it.
func (r *rig) ends(t *testing.T, code int32) {
	t.Helper()
	phase, status := corev1.PodSucceeded, batchv1.JobStatus{Succeeded: 1, Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}}
	if code != 0 {
		phase, status = corev1.PodFailed, batchv1.JobStatus{Failed: 1, Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}}
	}
	state := stateIn(phase)
	state.Terminated.ExitCode = code
	ctx := context.Background()
	pod, err := r.kube.CoreV1().Pods(namespace).Get(ctx, "job-1-x", metav1.GetOptions{})
	require.NoError(t, err)
	pod.Status = corev1.PodStatus{Phase: phase, ContainerStatuses: []corev1.ContainerStatus{{Name: "main", State: state}}}
	_, err = r.kube.CoreV1().Pods(namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	job, err := r.kube.BatchV1().Jobs(namespace).Get(ctx, "job-1", metav1.GetOptions{})
	require.NoError(t, err)
	job.Status = status
	_, err = r.kube.BatchV1().Jobs(namespace).UpdateStatus(ctx, job, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// The worker tells execution-controller when the node's code started as soon as
// the pod's telemetry process told it, in continuo's server time. Once the pod
// ended, the exit record holds the numbers of the last send, and the worker seals
// them on the attempt's Job with the moments, which are there by its own clock.
func TestWhatAPodSendsReachesItsAttemptsProgressAndItsExitRecord(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	r.runOwner(t, nil)

	r.sends(t, spent(2*time.Second, 200), trace(ran(2*time.Second), inserted()))

	progress := r.tells(t, func(told protocol.Outgoing) bool {
		return told.Progress != nil && !told.Progress.Telemetry.CodeStartedAt.IsZero()
	}).Progress
	assert.Equal(t, podStartedOnC, progress.Telemetry.MainContainerStartedAt)
	assert.Equal(t, podStartedOnC.Add(1500*time.Millisecond), progress.Telemetry.CodeStartedAt)

	r.sends(t, spent(3*time.Second, 300), trace(ran(3*time.Second, boolean(nodetelemetry.AttrLastSend, true)), inserted()))
	r.ends(t, 0)

	exit := r.tells(t, func(told protocol.Outgoing) bool { return told.Exit != nil }).Exit
	assert.Equal(t, podStartedOnC, exit.Telemetry.MainContainerStartedAt)
	assert.Equal(t, podStartedOnC.Add(1500*time.Millisecond), exit.Telemetry.CodeStartedAt)
	assert.Equal(t, podStartedOnC.Add(3*time.Second), exit.Telemetry.RuntimeExitedAt)
	assert.Equal(t, model.NodeTelemetry{CPUTime: ptr(1500 * time.Millisecond), MemoryPeakBytes: ptr(int64(300)),
		RuntimeStart: ptr(1250 * time.Millisecond), WarehouseTime: ptr(500 * time.Millisecond), RuntimeWork: ptr(250 * time.Millisecond),
		QueryTotals: []model.QueryTotals{{Kind: "INSERT", Count: 1, Time: 500 * time.Millisecond, Rows: ptr(int64(7))}},
		Queries: []model.ListedQuery{{Position: 1, Kind: "INSERT", Table: "analytics.orders", SentAfter: 1500 * time.Millisecond, Time: 500 * time.Millisecond,
			Rows: ptr(int64(7))}}}, exit.NodeTelemetry)

	onTheJob, err := r.jobs().List(context.Background())
	require.NoError(t, err)
	require.Len(t, onTheJob, 1)
	sealed := onTheJob[0].Sealed
	require.NotNil(t, sealed)
	assert.Equal(t, podStartedOn, sealed.Telemetry.MainContainerStartedAt)
	assert.Equal(t, podStartedOn.Add(3*time.Second), sealed.Telemetry.RuntimeExitedAt)
	want := *exit
	want.Telemetry = sealed.Telemetry
	assert.Equal(t, want, protocol.Exit{Record: *sealed})
	assert.Equal(t, sealed.Sealed().Digest, sealed.Digest, "what a restarted worker reads is what was sealed")
}

// numbersCalls is an execution-controller that takes the live numbers of every
// attempt. Its real counterpart, the connector's Numbers calls over grpccarrier, is
// covered by grpccarrier's tests against a fake execution-controller and by
// execution-controller's workergrpc tests; a worker test cannot run
// execution-controller itself.
type numbersCalls chan numbersOf

type numbersOf struct {
	attempt string
	numbers model.LiveNumbers
}

func (c numbersCalls) OpenNumbers(_ context.Context, attempt string) (ports.NumbersCall, string, error) {
	return numbersCall{c, attempt}, "", nil
}

type numbersCall struct {
	calls   numbersCalls
	attempt string
}

func (c numbersCall) Send(n model.LiveNumbers) error {
	c.calls <- numbersOf{c.attempt, n}
	return nil
}

func (numbersCall) Close() {}

// While its pod runs, what the pod sends is what execution-controller gets as the
// attempt's live numbers: the memory the container uses now, and the query that
// waits, beside the numbers so far.
func TestWhatAPodSendsReachesExecutionControllerAsLiveNumbers(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	got := make(numbersCalls, 10)
	r.runOwner(t, livenumbers.New(t.Context(), got, slog.New(slog.DiscardHandler)))

	usage := spent(2*time.Second, 200)
	usage.ResourceMetrics[0].ScopeMetrics[0].Metrics = append(usage.ResourceMetrics[0].ScopeMetrics[0].Metrics,
		&metricspb.Metric{Name: nodetelemetry.MetricContainerMemoryWorkingSet, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: nanosOf(podStarted.Add(2 * time.Second)), Value: &metricspb.NumberDataPoint_AsInt{AsInt: 150}}}}}})
	runs := ran(2 * time.Second)
	runs.Events = append(runs.Events, &tracepb.Span_Event{Name: nodetelemetry.EventQueryWaiting, TimeUnixNano: nanosOf(podStarted.Add(1900 * time.Millisecond)),
		Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "SELECT"), whole(nodetelemetry.AttrQueryPosition, 2)}})
	r.sends(t, usage, trace(runs, inserted()))

	sent := within(t, got, "execution-controller got no live numbers")
	assert.Equal(t, numbersOf{"a-1", model.LiveNumbers{Stage: model.AttemptStageWarehouseTime, MemoryBytes: new(int64(150)),
		Waiting: &model.WaitingQuery{Position: 2, Kind: "SELECT", Time: 100 * time.Millisecond},
		SoFar: model.NodeTelemetry{CPUTime: new(time.Second), MemoryPeakBytes: new(int64(200)),
			RuntimeStart: new(1250 * time.Millisecond), WarehouseTime: new(500 * time.Millisecond), RuntimeWork: new(250 * time.Millisecond),
			QueryTotals: []model.QueryTotals{{Kind: "INSERT", Count: 1, Time: 500 * time.Millisecond, Rows: new(int64(7))}},
			Queries: []model.ListedQuery{{Position: 1, Kind: "INSERT", Table: "analytics.orders", SentAfter: 1500 * time.Millisecond, Time: 500 * time.Millisecond,
				Rows: new(int64(7))}}}}}, sent)
}

// sentSelects is a traces request of a node that sent so many SELECTs, each a
// millisecond slower than the one before. It lists those from the place from on.
func sentSelects(ranFor time.Duration, count, from int64, more ...*commonpb.KeyValue) *tracepb.TracesData {
	runs := ran(ranFor, more...)
	runs.Events = []*tracepb.Span_Event{{Name: nodetelemetry.EventQueryTotals, Attributes: []*commonpb.KeyValue{
		text(nodetelemetry.AttrDBOperationName, "SELECT"), whole(nodetelemetry.AttrQueryCount, count), double(nodetelemetry.AttrQueryTime, 0.5)}}}
	spans := []*tracepb.Span{runs}
	for position := from; position <= count; position++ {
		sent := podStarted.Add(time.Duration(position) * time.Millisecond)
		spans = append(spans, &tracepb.Span{Name: "SELECT", SpanId: fmt.Appendf(nil, "q%07d", position),
			StartTimeUnixNano: nanosOf(sent), EndTimeUnixNano: nanosOf(sent.Add(time.Duration(position) * time.Millisecond)),
			Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "SELECT"), whole(nodetelemetry.AttrQueryPosition, position)}})
	}
	return trace(spans...)
}

// A worker that restarts loses the queries it had. The pod's next send lists the
// queries of the whole attempt again, and says so: of 350 it lists the slowest 300,
// which alone could as well be those that ended last. So the page of the running node
// has its query list again, and so has the exit record of a main container that is
// killed at once after that.
func TestAWholeQueryListAfterARestartReachesTheLiveNumbersAndTheExitRecord(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	r.sends(t, spent(time.Second, 100), sentSelects(time.Second, 100, 1))
	r.restarts(t)
	got := make(numbersCalls, 10)
	r.runOwner(t, livenumbers.New(t.Context(), got, slog.New(slog.DiscardHandler)))
	listsTheSlowest := func(list []model.ListedQuery) {
		t.Helper()
		if assert.Len(t, list, 300) {
			assert.Equal(t, []int64{51, 350}, []int64{list[0].Position, list[299].Position})
		}
	}

	r.sends(t, spent(3*time.Second, 200), sentSelects(3*time.Second, 350, 51, boolean(nodetelemetry.AttrWholeQueryList, true)))

	live := within(t, got, "execution-controller got no live numbers").numbers
	assert.Equal(t, int64(350), live.SoFar.QueryTotals[0].Count)
	listsTheSlowest(live.SoFar.Queries)

	r.ends(t, 137)

	exit := r.tells(t, func(told protocol.Outgoing) bool { return told.Exit != nil }).Exit
	assert.Equal(t, int64(350), exit.NodeTelemetry.QueryTotals[0].Count)
	listsTheSlowest(exit.NodeTelemetry.Queries)
}

// A send has at most as many queries as the list the worker keeps, so the last
// send alone gives the whole list.
func TestTheQueryListIsAsLongAsTheOneOfASend(t *testing.T) {
	assert.Equal(t, nodetelemetry.PortQueryLimit, telemetry.MaxQueries)
}

// The worker keeps what a pod sends only for an attempt it follows. A pod can
// still run after its attempt's exit record was sealed: its requests are refused,
// so nobody takes them for kept.
func TestASendOfAnAttemptTheWorkerDoesNotFollowIsRefused(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	r.addJob(t, "job-2", "a-2", corev1.PodRunning)
	var a answer
	require.Eventually(t, func() bool {
		a = r.sendsAs(t, "job-2-x", nodetelemetry.PortMetricsPath, spent(time.Second, 100))
		return a.body == "attempt a-2 ended, or the worker does not follow it\n"
	}, wait, 10*time.Millisecond, "the last answer: %+v", &a)

	assert.Equal(t, http.StatusForbidden, a.status)
	assert.Positive(t, r.refused(t, "no_live_pod"))
	assert.Zero(t, r.taken(t, "metrics"))
}
