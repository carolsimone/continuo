package main

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

const mib = int64(1) << 20

// Asked for, the telemetry process tells the worker of the attempt while the
// node's command still runs, and once more when it has ended.
func TestTheWorkerHearsOfARunningNodeAndOnceItEnded(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start(untilFile("heard")+"; echo done", port.env())
	first := port.waitFor(1, nodetelemetry.PortTracesPath)
	p.touch("heard")

	assert.Equal(t, 0, r.wait())
	assert.Equal(t, "done\n", r.stdout.String())
	assert.Empty(t, r.stderr.String())
	assert.False(t, first.isLast(t))
	assert.NotEmpty(t, port.lastSends())
}

// Every send is one request with the three metrics and then one with the
// runtime span, each as the span list describes it.
func TestASendHoldsTheThreeMetricsAndTheRuntimeSpan(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))
	p.writeCounters(cgroupForTest, 1500*time.Millisecond, 300*mib, 100*mib)
	before := uint64(time.Now().UnixNano())

	r := p.start(untilFile("heard"), port.env())
	port.waitFor(1, nodetelemetry.PortTracesPath)
	p.touch("heard")
	require.Equal(t, 0, r.wait())

	first := port.to(nodetelemetry.PortTracesPath)[0].runtimeSpan(t)
	require.Len(t, first.GetTraceId(), 16)
	require.Len(t, first.GetSpanId(), 8)
	assert.NotEqual(t, make([]byte, 16), first.GetTraceId())
	assert.NotEqual(t, make([]byte, 8), first.GetSpanId())
	assert.Greater(t, first.GetStartTimeUnixNano(), before)
	var paths []string
	for _, s := range port.all() {
		paths = append(paths, s.path)
		assert.Equal(t, "POST", s.method)
		assert.Equal(t, nodetelemetry.PortContentType, s.contentType)
		assert.Equal(t, "Bearer "+podToken("one"), s.authorization)
	}
	sends := port.to(nodetelemetry.PortTracesPath)
	assert.Equal(t, slices.Repeat([]string{nodetelemetry.PortMetricsPath, nodetelemetry.PortTracesPath}, len(sends)), paths)

	for _, s := range sends {
		span := s.runtimeSpan(t)
		assert.Equal(t, nodetelemetry.SpanRuntime, span.GetName())
		assert.Equal(t, tracepb.Span_SPAN_KIND_INTERNAL, span.GetKind())
		assert.Equal(t, first.GetTraceId(), span.GetTraceId())
		assert.Equal(t, first.GetSpanId(), span.GetSpanId())
		assert.Empty(t, span.GetParentSpanId())
		assert.Equal(t, first.GetStartTimeUnixNano(), span.GetStartTimeUnixNano())
		assert.Greater(t, span.GetEndTimeUnixNano(), span.GetStartTimeUnixNano())
		assert.Less(t, span.GetEndTimeUnixNano(), uint64(s.at.UnixNano()))
	}
	for _, s := range port.to(nodetelemetry.PortMetricsPath) {
		memory := s.metric(t, nodetelemetry.MetricContainerMemoryWorkingSet)
		assert.Equal(t, "By", memory.GetUnit())
		assert.False(t, memory.GetSum().GetIsMonotonic(), "an updowncounter")
		assert.Equal(t, metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, memory.GetSum().GetAggregationTemporality())
		assert.Equal(t, 200*mib, s.workingSet(t))
		peak := s.metric(t, nodetelemetry.MetricMemoryPeak)
		assert.Equal(t, "By", peak.GetUnit())
		assert.Equal(t, 200*mib, s.peak(t))
		cpu := s.metric(t, nodetelemetry.MetricContainerCPUTime)
		assert.Equal(t, "s", cpu.GetUnit())
		assert.True(t, cpu.GetSum().GetIsMonotonic(), "a counter")
		assert.Equal(t, metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, cpu.GetSum().GetAggregationTemporality())
		assert.InDelta(t, 1.5, s.cpuTime(t), 1e-9)
		for _, points := range [][]*metricspb.NumberDataPoint{memory.GetSum().GetDataPoints(), peak.GetGauge().GetDataPoints(), cpu.GetSum().GetDataPoints()} {
			require.Len(t, points, 1)
			assert.Equal(t, first.GetStartTimeUnixNano(), points[0].GetStartTimeUnixNano())
			assert.Greater(t, points[0].GetTimeUnixNano(), points[0].GetStartTimeUnixNano())
			assert.Less(t, points[0].GetTimeUnixNano(), uint64(s.at.UnixNano()))
		}
	}
}

// The runtime ends when the node's command ends. A process the command left
// behind can hold its output longer, for the 2 seconds mask waits.
func TestTheRuntimeSpanEndsWhenTheCommandEndedNotItsOutput(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start("sleep 30 & echo left", port.env())
	require.Equal(t, 0, r.wait())

	assert.Equal(t, "left\n", r.stdout.String())
	last := port.lastSends()
	require.NotEmpty(t, last)
	assert.Less(t, last[0].length(t), 2*time.Second)
}

// While the node runs, a second passes between two sends, and the span of each
// ends when it is sent. The last send does not wait for that second, and its
// span is the longest. A busy machine can hold one send up, hardly two in a row.
func TestARunningNodeSendsOnceASecondAndTheLastSendGoesAtOnce(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start(untilFile("heard"), port.env())
	port.waitFor(3, nodetelemetry.PortTracesPath)
	p.touch("heard")
	require.Equal(t, 0, r.wait())

	sends := port.to(nodetelemetry.PortTracesPath)
	require.Len(t, sends, 4)
	assert.GreaterOrEqual(t, sends[1].length(t), time.Second)
	assert.GreaterOrEqual(t, sends[2].length(t), 2*time.Second)
	assert.Less(t, min(sends[1].length(t)-sends[0].length(t), sends[2].length(t)-sends[1].length(t)), 1500*time.Millisecond)
	assert.Greater(t, sends[3].length(t), sends[2].length(t))
	assert.Less(t, sends[3].at.Sub(sends[2].at), 900*time.Millisecond)
	assert.Equal(t, sends[3:], port.lastSends(), "no send before the end is the last one")
}

// Each send has the container's counters as they are then, and says when it
// read them. The peak stays when the memory falls, and the last send reads the
// counters once more when the node has ended.
func TestTheNumbersFollowTheCounters(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))
	p.writeCounters(cgroupForTest, 1*time.Second, 300*mib, 100*mib)
	p.writeCounters("final", 9750*time.Millisecond, 60*mib, 10*mib)

	r := p.start(untilFile("heard")+"; mv final/* cgroup/", port.env())
	first := port.waitFor(1, nodetelemetry.PortMetricsPath)
	p.writeCounters(cgroupForTest, 2*time.Second, 700*mib, 100*mib)
	second := port.waitFor(2, nodetelemetry.PortMetricsPath)
	p.touch("heard")
	require.Equal(t, 0, r.wait())

	numbers := port.to(nodetelemetry.PortMetricsPath)
	last := numbers[len(numbers)-1]
	assert.Equal(t, []int64{200 * mib, 600 * mib, 50 * mib}, []int64{first.workingSet(t), second.workingSet(t), last.workingSet(t)})
	assert.Equal(t, []int64{200 * mib, 600 * mib, 600 * mib}, []int64{first.peak(t), second.peak(t), last.peak(t)})
	assert.InDeltaSlice(t, []float64{1, 2, 9.75}, []float64{first.cpuTime(t), second.cpuTime(t), last.cpuTime(t)}, 1e-9)
	assert.GreaterOrEqual(t, second.readAfter(t), time.Second)
}

// On a machine that uses cgroup v1 the files are not there. The worker still
// gets the spans, and no metric, so it knows the numbers were not measured.
func TestWithoutCgroupV2TheWorkerGetsNoMetrics(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start("exit 3", port.env())

	assert.Equal(t, 3, r.wait())
	assert.Empty(t, r.stderr.String())
	assert.NotEmpty(t, port.lastSends())
	assert.Empty(t, port.to(nodetelemetry.PortMetricsPath))
}

// The worker's clock is 90 seconds ahead of the machine's here, and the worker
// takes 200 ms to answer, which is no part of the offset. The first send comes
// before any answer. On a busy machine its own answer can come too late, so the
// test asks for an offset from the third send on. A slow answer makes a rough
// offset, and the surest one stays. So the test checks the last send's, which had
// the most answers to choose from.
func TestEverySendAfterTheFirstAnswerHasTheClockOffset(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t, func(port *telemetryPort) {
		port.ahead = 90 * time.Second
		port.status = func(*sent) int { time.Sleep(200 * time.Millisecond); return 200 }
	})
	p.writeToken(podToken("one"))

	r := p.start(untilFile("heard"), port.env())
	port.waitFor(4, nodetelemetry.PortTracesPath)
	p.touch("heard")
	require.Equal(t, 0, r.wait())

	sends := port.to(nodetelemetry.PortTracesPath)
	assert.Nil(t, sends[0].attribute(t, nodetelemetry.AttrMachineClockOffset), "no answer yet, no offset")
	for _, s := range sends[2:] {
		require.NotNil(t, s.attribute(t, nodetelemetry.AttrMachineClockOffset))
	}
	assert.InDelta(t, 90*time.Second, sends[len(sends)-1].clockOffset(t), float64(80*time.Millisecond))
}

// A request that waited on its way reads as a clock that is off by half the
// wait. A surer reading stays, so the offset does not move. A busy machine can
// hold one of the first two requests up, hardly both.
func TestARequestThatWaitedOnItsWayDoesNotMoveTheClockOffset(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t, func(port *telemetryPort) {
		port.onTheWay = func(n int) time.Duration {
			if n <= 2 {
				return 0
			}
			return 300 * time.Millisecond
		}
	})
	p.writeToken(podToken("one"))

	r := p.start(untilFile("heard"), port.env())
	port.waitFor(4, nodetelemetry.PortTracesPath)
	p.touch("heard")
	require.Equal(t, 0, r.wait())

	sends := port.to(nodetelemetry.PortTracesPath)
	for _, s := range sends[3:] {
		assert.Equal(t, sends[2].clockOffset(t), s.clockOffset(t))
	}
}
