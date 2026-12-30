package run

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/stretchr/testify/assert"
)

func TestRetryable_RetriesTaskResourceInfraAndStartFailures(t *testing.T) {
	decisions := map[model.FailureClass]bool{
		model.FailureClassTask:     true,
		model.FailureClassResource: true,
		model.FailureClassInfra:    true,
		model.FailureClassStart:    true,
		model.FailureClassTimeout:  false,
		model.FailureClassInvalid:  false,
	}
	for _, c := range model.FailureClasses() {
		want, decided := decisions[c]
		assert.True(t, decided, "failure class %q has no retry decision in this test", c)
		assert.Equal(t, want, Retryable(c), "class %q", c)
	}
	assert.False(t, Retryable(""), "a failure without a class is not retried")
}

func TestAttempt_ApplyRanksTheReport(t *testing.T) {
	started := time.Date(2026, 10, 20, 23, 1, 24, 0, time.UTC)
	tests := []struct {
		name            string
		from            AttemptStatus
		report          AttemptStatus
		applied, change bool
		want            AttemptStatus
	}{
		{"queued after dispatched", AttemptDispatched, AttemptQueued, true, true, AttemptQueued},
		{"running after queued", AttemptQueued, AttemptRunning, true, true, AttemptRunning},
		{"a final report after its lost predecessors", AttemptDispatched, AttemptSucceeded, true, true, AttemptSucceeded},
		{"the answer to a question about a running attempt", AttemptRunning, AttemptRunning, true, false, AttemptRunning},
		{"a late queued after running", AttemptRunning, AttemptQueued, false, false, AttemptRunning},
		{"a replayed final", AttemptFailed, AttemptFailed, false, false, AttemptFailed},
		{"a final after another final", AttemptSucceeded, AttemptFailed, false, false, AttemptSucceeded},
		{"a report for a stopped attempt", AttemptStopped, AttemptRunning, false, false, AttemptStopped},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := Attempt{Status: tc.from}
			rep := AttemptReport{Status: tc.report, StartedAt: &started}
			if tc.report == AttemptFailed {
				rep.FailureReason = model.FailureReasonExitCode
			}
			applied, changed := a.Apply(rep)
			assert.Equal(t, tc.applied, applied, "applied")
			assert.Equal(t, tc.change, changed, "status changed")
			assert.Equal(t, tc.want, a.Status)
			if tc.applied {
				assert.Equal(t, &started, a.StartedAt, "an applied report's facts are kept")
			} else {
				assert.Nil(t, a.StartedAt, "a report that is not applied changes nothing")
			}
		})
	}
}

func TestAttempt_ApplyKeepsEveryFactTheReportCarries(t *testing.T) {
	queued := time.Date(2026, 10, 20, 23, 1, 20, 0, time.UTC)
	finished := queued.Add(31 * time.Second)
	secs, code := 27.8, int32(137)
	logKey, msg, stored := "logs/key", "OOMKilled", "parse-cache-reason"
	a := Attempt{Status: AttemptRunning, QueuedAt: &queued, ParseCacheReason: &stored}

	applied, changed := a.Apply(AttemptReport{
		Status: AttemptFailed, FinishedAt: &finished, ExecutionSeconds: &secs, ExitCode: &code,
		FailureReason: model.FailureReasonOOMKilled, ErrorMessage: &msg, LogS3Key: &logKey,
	})

	assert.True(t, applied)
	assert.True(t, changed)
	assert.Equal(t, AttemptFailed, a.Status)
	assert.Equal(t, &queued, a.QueuedAt, "a fact the report omits keeps its stored value")
	assert.Equal(t, &finished, a.FinishedAt)
	assert.Equal(t, &secs, a.ExecutionSeconds)
	assert.Equal(t, &code, a.ExitCode)
	assert.Equal(t, "resource", *a.FailureClass, "the class is the reason's")
	assert.Equal(t, "oom_killed", *a.FailureReason)
	assert.Equal(t, &msg, a.ErrorMessage)
	assert.Equal(t, &logKey, a.LogS3Key)
	assert.Equal(t, &stored, a.ParseCacheReason)
	assert.Zero(t, a.NextCheckIn, "a final attempt is never asked about")
}

// An applied report adds what it tells to the node telemetry the attempt keeps;
// an attempt that keeps none stays without.
func TestAttempt_ApplyAddsToTheNodeTelemetryItKeeps(t *testing.T) {
	ready := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	after := func(seconds int) *time.Time {
		at := ready.Add(time.Duration(seconds) * time.Second)
		return &at
	}
	first, second, machine := "orders-a", "orders-b", "machine-1"
	cpu, start, warehouse, work := 6*time.Second, 5*time.Second, 11*time.Second, time.Second
	measured := model.NodeTelemetry{
		CPUTime: &cpu, RuntimeStart: &start, WarehouseTime: &warehouse, RuntimeWork: &work,
		QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 1, Time: warehouse}},
		Queries:     []model.ListedQuery{{Position: 1, Kind: "SELECT", SentAfter: start, Time: warehouse}},
	}
	for _, tc := range []struct {
		name   string
		kept   AttemptTelemetry
		report AttemptReport
		want   AttemptTelemetry
	}{
		{
			"every fact of a report to an attempt that was told nothing",
			AttemptTelemetry{TaskReadyAt: &ready},
			AttemptReport{JobCreatedAt: after(1), PodHasMachineAt: after(2), PodName: &first, MachineName: &machine},
			AttemptTelemetry{TaskReadyAt: &ready, JobCreatedAt: after(1), PodHasMachineAt: after(2), PodName: first, MachineName: machine},
		},
		{
			"nothing of a report that tells none",
			AttemptTelemetry{TaskReadyAt: &ready, JobCreatedAt: after(1), PodName: first},
			AttemptReport{},
			AttemptTelemetry{TaskReadyAt: &ready, JobCreatedAt: after(1), PodName: first},
		},
		{
			"no later time once one is known",
			AttemptTelemetry{JobCreatedAt: after(1), PodHasMachineAt: after(2), PodName: first, MachineName: machine},
			AttemptReport{JobCreatedAt: after(5), PodHasMachineAt: after(6), PodName: &first, MachineName: &machine},
			AttemptTelemetry{JobCreatedAt: after(1), PodHasMachineAt: after(2), PodName: first, MachineName: machine},
		},
		{
			"the memory limit, which a report without one does not take away",
			AttemptTelemetry{JobCreatedAt: after(1), MemoryLimitBytes: new(int64(1 << 30))},
			AttemptReport{JobCreatedAt: after(1)},
			AttemptTelemetry{JobCreatedAt: after(1), MemoryLimitBytes: new(int64(1 << 30))},
		},
		{
			"the memory limit told first",
			AttemptTelemetry{MemoryLimitBytes: new(int64(1 << 30))},
			AttemptReport{MemoryLimitBytes: new(int64(2 << 30))},
			AttemptTelemetry{MemoryLimitBytes: new(int64(1 << 30))},
		},
		{
			"a memory limit told after the rest",
			AttemptTelemetry{JobCreatedAt: after(1)},
			AttemptReport{MemoryLimitBytes: new(int64(1 << 30))},
			AttemptTelemetry{JobCreatedAt: after(1), MemoryLimitBytes: new(int64(1 << 30))},
		},
		{
			"nothing of another pod once one has a machine",
			AttemptTelemetry{PodName: first, MachineName: machine},
			AttemptReport{PodHasMachineAt: after(6), PodName: &second, MachineName: &machine},
			AttemptTelemetry{PodName: first, MachineName: machine},
		},
		{
			"no second pod while none has a machine",
			AttemptTelemetry{PodName: first},
			AttemptReport{PodName: &second},
			AttemptTelemetry{PodName: first},
		},
		{
			"the pod that got a machine in place of one that has none",
			AttemptTelemetry{JobCreatedAt: after(1), PodName: first},
			AttemptReport{JobCreatedAt: after(1), PodHasMachineAt: after(6), PodName: &second, MachineName: &machine},
			AttemptTelemetry{JobCreatedAt: after(1), PodHasMachineAt: after(6), PodName: second, MachineName: machine},
		},
		{
			"no pod without a machine in place of the one that has it",
			AttemptTelemetry{PodHasMachineAt: after(6), PodName: second, MachineName: machine},
			AttemptReport{JobCreatedAt: after(1), PodName: &first},
			AttemptTelemetry{JobCreatedAt: after(1), PodHasMachineAt: after(6), PodName: second, MachineName: machine},
		},
		{
			"the pod's own moments",
			AttemptTelemetry{TaskReadyAt: &ready},
			AttemptReport{MainContainerStartedAt: after(3), CodeStartedAt: after(8), RuntimeExitedAt: after(20)},
			AttemptTelemetry{TaskReadyAt: &ready, MainContainerStartedAt: after(3), CodeStartedAt: after(8), RuntimeExitedAt: after(20)},
		},
		{
			"none of the pod's moments again once it is known",
			AttemptTelemetry{MainContainerStartedAt: after(3), CodeStartedAt: after(8)},
			AttemptReport{MainContainerStartedAt: after(4), CodeStartedAt: after(9), RuntimeExitedAt: after(20)},
			AttemptTelemetry{MainContainerStartedAt: after(3), CodeStartedAt: after(8), RuntimeExitedAt: after(20)},
		},
		{
			"the numbers the report of its end carries",
			AttemptTelemetry{TaskReadyAt: &ready},
			AttemptReport{NodeTelemetry: &measured},
			AttemptTelemetry{TaskReadyAt: &ready, Measured: measured},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kept, before := tc.kept, tc.kept
			a := Attempt{Status: AttemptQueued, Telemetry: &kept}
			tc.report.Status = AttemptQueued

			applied, _ := a.Apply(tc.report)

			assert.True(t, applied)
			assert.Equal(t, &tc.want, a.Telemetry)
			assert.Equal(t, before, kept, "whoever else holds the attempt's telemetry sees no change")
		})
	}

	t.Run("nothing to an attempt that keeps none", func(t *testing.T) {
		a := Attempt{Status: AttemptQueued}
		applied, _ := a.Apply(AttemptReport{Status: AttemptRunning, JobCreatedAt: after(1), PodName: &first})
		assert.True(t, applied)
		assert.Nil(t, a.Telemetry)
	})
}

// An applied report copies the dependents check findings it carries; a report
// without findings keeps the stored ones.
func TestAttemptReport_ApplyCopiesTheDependentsCheckFindings(t *testing.T) {
	findings := &seedreload.Findings{
		DropSemantics: "cascade", Completeness: "complete", Checked: true,
		Dependents: []seedreload.Dependent{{Schema: "stg", Name: "v", Kind: "view", Depth: 1, Allowed: true}},
	}
	a := Attempt{Status: AttemptRunning}

	applied, _ := a.Apply(AttemptReport{Status: AttemptFailed, FailureReason: model.FailureReasonUnownedDependents, DependentsCheck: findings})

	assert.True(t, applied)
	assert.Equal(t, findings, a.DependentsCheck)

	b := Attempt{Status: AttemptRunning, DependentsCheck: findings}
	b.Apply(AttemptReport{Status: AttemptRunning})
	assert.Equal(t, findings, b.DependentsCheck, "a report without findings keeps the stored ones")
}

// run-controller asks about an attempt it has heard nothing of: an unacknowledged one
// after 5 minutes, then 10, 20, 40 and every 60; an acknowledged one after 30
// minutes of silence, and every 30 after that.
func TestNextCheckAfter(t *testing.T) {
	for checks, want := range map[int]time.Duration{
		0: 5 * time.Minute, 1: 10 * time.Minute, 2: 20 * time.Minute, 3: 40 * time.Minute,
		4: 60 * time.Minute, 9: 60 * time.Minute,
	} {
		assert.Equal(t, want, NextCheckAfter(AttemptDispatched, checks), "dispatched, %d checks sent", checks)
	}
	for _, s := range []AttemptStatus{AttemptQueued, AttemptRunning} {
		assert.Equal(t, 30*time.Minute, NextCheckAfter(s, 0), s)
		assert.Equal(t, 30*time.Minute, NextCheckAfter(s, 7), s)
	}
	for _, s := range []AttemptStatus{AttemptSucceeded, AttemptFailed, AttemptStopped} {
		assert.Zero(t, NextCheckAfter(s, 0), s)
	}
}

// run-controller re-sends the cancel for an attempt it asked to stop after 5 minutes,
// then 10, 20, 40 and every 60.
func TestNextStopCheckAfter(t *testing.T) {
	for checks, want := range map[int]time.Duration{
		0: 5 * time.Minute, 1: 10 * time.Minute, 2: 20 * time.Minute, 3: 40 * time.Minute,
		4: 60 * time.Minute, 9: 60 * time.Minute,
	} {
		assert.Equal(t, want, NextStopCheckAfter(checks), "%d re-sends", checks)
	}
}

func TestAttempt_ApplySetsTheNextCheckOfAnOpenAttempt(t *testing.T) {
	a := Attempt{Status: AttemptQueued}
	a.Apply(AttemptReport{Status: AttemptRunning})
	assert.Equal(t, 30*time.Minute, a.NextCheckIn)
}

// A declared timeout is the timeout, even when it equals the install's
// default; a node that declares none gets the default.
func TestEffectiveTimeout_IsTheDeclaredTimeoutElseTheDefault(t *testing.T) {
	d := TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour}
	eightHours, oneDay := 28800, 86400
	cases := map[string]struct {
		declared     *int
		want         time.Duration
		wantDeclared bool
	}{
		"declared":                      {&eightHours, 8 * time.Hour, true},
		"undeclared":                    {nil, 24 * time.Hour, false},
		"declared equal to the default": {&oneDay, 24 * time.Hour, true},
	}
	for name, c := range cases {
		timeout, declared := EffectiveTimeout(c.declared, d)
		assert.Equal(t, c.want, timeout, name)
		assert.Equal(t, c.wantDeclared, declared, name)
	}
}

func TestTaskTimeout_IsTheNodesDeclaredTimeoutElseTheDefault(t *testing.T) {
	d := TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour}
	declared := 7200
	assert.Equal(t, 2*time.Hour, TaskTimeout(topology.Node{TimeoutSeconds: &declared}, d))
	assert.Equal(t, 24*time.Hour, TaskTimeout(topology.Node{}, d))
}
