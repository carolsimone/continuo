package observer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func unitObserver(q *fakeQueue, observed *fakeObserved) *Observer {
	return New(Config{StartTimeout: time.Minute, Workers: 1}, Deps{
		Observed: observed, Cache: &fakeCache{}, Queue: q, Metrics: &fakeMetrics{},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestProcessNext_RetriesANameThatFailedAndForgetsOneThatDidNot(t *testing.T) {
	q := &fakeQueue{ready: []string{"job-a"}}
	o := unitObserver(q, &fakeObserved{err: errBoom})
	require.True(t, o.processNext(context.Background()))
	assert.Equal(t, []string{"job-a"}, q.retried, "a failure is retried with backoff")
	assert.Equal(t, []string{"job-a"}, q.done)

	q = &fakeQueue{ready: []string{"job-b"}}
	o = unitObserver(q, &fakeObserved{})
	require.True(t, o.processNext(context.Background()))
	assert.Equal(t, []string{"job-b"}, q.forgot, "a name with no deployment is processed and forgotten")
	assert.False(t, o.processNext(context.Background()), "a shut-down queue stops the worker")
}

func TestRun_QueuesEveryStartedDeploymentAndStopsWithItsContext(t *testing.T) {
	q := &fakeQueue{}
	o := unitObserver(q, &fakeObserved{names: []string{"job-a", "job-b"}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- o.Run(ctx) }()
	require.Eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return len(q.added) == 2
	}, 5*time.Second, 10*time.Millisecond, "Run resyncs as it starts")
	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop with its context")
	}
}

func TestProcess_WaitsForTheCacheToSync(t *testing.T) {
	q := &fakeQueue{}
	o := unitObserver(q, &fakeObserved{err: errBoom})
	o.deps.Cache = &fakeCache{notSynced: true}
	require.NoError(t, o.Process(context.Background(), "job-a"), "nothing is read before the cache syncs")
	assert.Equal(t, time.Second, q.after["job-a"], "the name is queued again a second later")
}

// dependentsCheckBlock frames, with the sentinels, the result block the seed
// dependents check prints: an error carries one failure and a message that starts
// with its reason.
func dependentsCheckBlock(status, reason, extra string) string {
	message, failures := "", 0
	if status == "error" {
		failures = 1
		if reason != "" {
			message = reason + ": bi.fx_rates_report (view, owner bi)"
		}
	}
	reasonField := ""
	if reason != "" {
		reasonField = fmt.Sprintf(`"reason":%q,`, reason)
	}
	body := fmt.Sprintf(`{"schema_version":1,"status":%q,"message":%q,"failures":%d,"unique_id":"analytics.seed_fx_rates_eur",%s"op":"dependents_check","drop_semantics":"cascade","completeness":"exact",%s}`,
		status, message, failures, reasonField, extra)
	return validationresult.SentinelBegin + "\n" + body + "\n" + validationresult.SentinelEnd
}

// probeBlock frames, with the sentinels, the result block of the view probe:
// views is the JSON array of its answers. A block that is not checked says the
// warehouse was unreachable.
func probeBlock(checked bool, views string) string {
	message, reason := "", ""
	if !checked {
		message, reason = "warehouse_unreachable: connection refused", `,"reason":"warehouse_unreachable"`
	}
	body := fmt.Sprintf(`{"schema_version":1,"status":"success","message":%q,"failures":0,"unique_id":"analytics.seed_fx_rates_eur","op":"probe_views","checked":%t,"views":%s%s}`,
		message, checked, views, reason)
	return validationresult.SentinelBegin + "\n" + body + "\n" + validationresult.SentinelEnd
}

func observerWithLogs(t *testing.T, logs *fakeLogs) *Observer {
	t.Helper()
	o := unitObserver(&fakeQueue{}, &fakeObserved{})
	o.deps.Logs, o.deps.Uploader = logs, &fakeUploader{}
	return o
}

// seedDeployment is a production attempt of a seed whose pod runs a dependents check
// in mode.
func seedDeployment(mode seedreload.DependentsCheckMode) *model.Deployment {
	return model.NewDeployment(command.DeployTask{
		TaskID: "task-1", RunID: "run-1", JobName: "analytics-seed-1", ProjectName: "analytics",
		SchemaName: "analytics", TableName: "seed_fx_rates_eur", NodeType: string(pkgmodel.NodeTypeDbtSeed),
		DependentsCheck: &seedreload.DependentsCheck{Mode: mode, Relation: "analytics.seed_fx_rates_eur"},
	}, nil, time.Now())
}

func TestReadLogs_ACheckThatFoundAnUnownedViewFailsTheAttemptUnownedDependents(t *testing.T) {
	block := dependentsCheckBlock("error", "unowned_dependents", `"checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]`)
	o := observerWithLogs(t, &fakeLogs{full: block, containers: map[string]string{model.DependentsCheckContainer: block}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Equal(t, pkgmodel.FailureReasonUnownedDependents, f.Reason)
	assert.Equal(t, pkgmodel.FailureClassInvalid, f.Class())
	assert.Contains(t, f.LogMessage, "bi.fx_rates_report (view, owner bi)")
	require.NotNil(t, f.DependentsCheck)
	assert.Equal(t, "bi.fx_rates_report", f.DependentsCheck.Outside()[0].Object())
}

// A pod log that cannot be read does not lose the dependents check's refusal: the
// dependents check container's log is read on its own, so the attempt still fails
// invalid unowned_dependents with its findings. No log key is kept, so the pod
// log is read again on the attempt's next observation.
func TestReadLogs_ADependentsCheckRefusalSurvivesAPodLogThatCannotBeRead(t *testing.T) {
	block := dependentsCheckBlock("error", "unowned_dependents", `"checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]`)
	o := observerWithLogs(t, &fakeLogs{podErr: errBoom, containers: map[string]string{model.DependentsCheckContainer: block}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Equal(t, pkgmodel.FailureReasonUnownedDependents, f.Reason)
	assert.Equal(t, pkgmodel.FailureClassInvalid, f.Class())
	require.NotNil(t, f.DependentsCheck)
	assert.Equal(t, "bi.fx_rates_report", f.DependentsCheck.Outside()[0].Object())
	assert.Empty(t, f.LogKey)
}

// The dependents check's own log decides the reason: the pod's main log, which holds
// nothing of it, is no part of it.
func TestReadLogs_ACheckBlockOnlyInTheDependentsCheckLogStillDecidesTheReason(t *testing.T) {
	block := dependentsCheckBlock("error", "unowned_dependents", `"checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]`)
	o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Equal(t, pkgmodel.FailureReasonUnownedDependents, f.Reason)
	assert.Contains(t, f.LogMessage, "unowned_dependents: bi.fx_rates_report")
	assert.Len(t, f.DependentsCheck.Dependents, 1)
}

func TestReadLogs_AnUnreachableWarehouseInCheckModeIsInfra(t *testing.T) {
	block := dependentsCheckBlock("error", "warehouse_unreachable", `"checked":false`)
	o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Equal(t, pkgmodel.FailureReasonWarehouseUnreachable, f.Reason)
	assert.Equal(t, pkgmodel.FailureClassInfra, f.Class())
	require.NotNil(t, f.DependentsCheck)
	assert.False(t, f.DependentsCheck.Checked)
}

func TestReadLogs_ACheckThatSucceededSetsNoReasonAndKeepsTheFindings(t *testing.T) {
	block := dependentsCheckBlock("success", "", `"checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":true}]`)
	o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Empty(t, f.Reason)
	require.NotNil(t, f.DependentsCheck)
	assert.True(t, f.DependentsCheck.Checked)
	assert.Empty(t, f.DependentsCheck.Outside())
}

func TestReadLogs_ACheckThatCouldNotListKeepsTheExitCodeMapping(t *testing.T) {
	block := dependentsCheckBlock("error", "", `"checked":false`)
	o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Empty(t, f.Reason, "no reason is decided, so the exit code classifies the attempt")
	require.NotNil(t, f.DependentsCheck)
	exit := int32(1)
	f.ExitCode = &exit
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(f).Reason)
}

func TestReadLogs_ReportModeNeverSetsAReason(t *testing.T) {
	for name, tc := range map[string]struct {
		block   string
		checked bool
	}{
		"what a check would conclude":  {dependentsCheckBlock("success", "unowned_dependents", `"checked":true`), true},
		"an unreachable warehouse":     {dependentsCheckBlock("success", "warehouse_unreachable", `"checked":false`), false},
		"a bad input":                  {dependentsCheckBlock("error", "", `"checked":false`), false},
		"an error that names a reason": {dependentsCheckBlock("error", "unowned_dependents", `"checked":true`), true},
	} {
		t.Run(name, func(t *testing.T) {
			o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: tc.block}})

			f := o.readLogs(context.Background(), seedDeployment(seedreload.ReportMode))

			assert.Empty(t, f.Reason)
			require.NotNil(t, f.DependentsCheck)
			assert.Equal(t, tc.checked, f.DependentsCheck.Checked)
		})
	}
}

func TestReadLogs_ADependentsCheckWithoutABlockKeepsTheExitCodeMapping(t *testing.T) {
	o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: "Traceback (most recent call last):\n  boom"}})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Empty(t, f.Reason)
	assert.Nil(t, f.DependentsCheck)
	exit := int32(1)
	f.ExitCode = &exit
	verdict := model.Classify(f)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, verdict.Reason)
	assert.Equal(t, pkgmodel.FailureClassTask, verdict.Reason.Class())
}

func TestReadLogs_ADependentsCheckLogThatCannotBeReadLeavesTheAttemptToItsExitCode(t *testing.T) {
	o := observerWithLogs(t, &fakeLogs{err: errBoom})

	f := o.readLogs(context.Background(), seedDeployment(seedreload.CheckMode))

	assert.Empty(t, f.Reason)
	assert.Nil(t, f.DependentsCheck)
}

// An attempt whose command asks for no dependents check never reads the dependents check
// container, whatever block a log holds.
func TestReadLogs_AnAttemptWithoutADependentsCheckReadsNoDependentsCheckLog(t *testing.T) {
	block := dependentsCheckBlock("error", "unowned_dependents", `"checked":true`)
	logs := &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}}
	o := observerWithLogs(t, logs)
	d := model.NewDeployment(command.DeployTask{TaskID: "task-1", JobName: "job-1", ProjectName: "s", SchemaName: "a", TableName: "b"}, nil, time.Now())

	f := o.readLogs(context.Background(), d)

	assert.Empty(t, f.Reason)
	assert.Nil(t, f.DependentsCheck)
}

// reportFindings are the findings of a report-mode dependents check: one view
// outside the allowed set, one inside it.
func reportFindings() *seedreload.Findings {
	return &seedreload.Findings{DropSemantics: "cascade", Completeness: "exact", Checked: true, Dependents: []seedreload.Dependent{
		{Schema: "analytics", Name: "fx_rates_current", Kind: "view", Owner: "analytics", Depth: 1, Allowed: true},
		{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1}}}
}

func succeededFacts(findings *seedreload.Findings) model.AttemptFacts {
	code := int32(0)
	return model.AttemptFacts{ExitCode: &code, JobSucceeded: true, DependentsCheck: findings}
}

func observerWithProber(p *fakeProber) *Observer {
	o := unitObserver(&fakeQueue{}, &fakeObserved{})
	o.deps.Prober = p
	return o
}

func TestProbeViews_ProbesTheViewsOutsideTheAllowedSetOfASucceededLoad(t *testing.T) {
	prober := &fakeProber{log: probeBlock(true, `[{"schema":"bi","name":"fx_rates_report","ok":false,"error":"VIEW_IS_STALE"}]`)}

	got := observerWithProber(prober).probeViews(context.Background(), seedDeployment(seedreload.ReportMode), succeededFacts(reportFindings()))

	require.Len(t, prober.requests, 1)
	assert.Equal(t, "analytics-seed-1", prober.requests[0].JobName)
	assert.Equal(t, "analytics.seed_fx_rates_eur", prober.requests[0].NodeID)
	assert.Equal(t, []string{"bi.fx_rates_report"}, prober.requests[0].Views)
	assert.Equal(t, []seedreload.Probe{{Schema: "bi", Name: "fx_rates_report", Error: "VIEW_IS_STALE"}}, got)
}

func TestProbeViews_SpellsEachViewAsTheDependentsCheckReportedIt(t *testing.T) {
	prober := &fakeProber{log: probeBlock(true, `[]`)}
	findings := reportFindings()
	findings.Dependents[1].Schema, findings.Dependents[1].Name = "BI", "Fx_Rates_Report"

	observerWithProber(prober).probeViews(context.Background(), seedDeployment(seedreload.ReportMode), succeededFacts(findings))

	assert.Equal(t, []string{"BI.Fx_Rates_Report"}, prober.requests[0].Views)
}

func TestProbeViews_DoesNotProbeWithoutAReasonTo(t *testing.T) {
	failed := succeededFacts(reportFindings())
	code := int32(1)
	failed.JobSucceeded, failed.ExitCode = false, &code
	allAllowed := reportFindings()
	allAllowed.Dependents[1].Allowed = true
	probed := reportFindings()
	probed.Probes = []seedreload.Probe{{Schema: "bi", Name: "fx_rates_report", OK: true}}

	for name, tc := range map[string]struct {
		dep   *model.Deployment
		facts model.AttemptFacts
	}{
		"the load failed":                          {seedDeployment(seedreload.ReportMode), failed},
		"nothing is outside the allowed set":       {seedDeployment(seedreload.ReportMode), succeededFacts(allAllowed)},
		"the dependents check ran in check mode":   {seedDeployment(seedreload.CheckMode), succeededFacts(reportFindings())},
		"the findings hold probes already":         {seedDeployment(seedreload.ReportMode), succeededFacts(probed)},
		"the dependents check printed no findings": {seedDeployment(seedreload.ReportMode), succeededFacts(nil)},
		"the command carries no dependents check":  {model.NewDeployment(command.DeployTask{TaskID: "t"}, nil, time.Now()), succeededFacts(reportFindings())},
		"the attempt is a release leg":             {model.NewSeedBuildDeployment(command.ValidationDeployTask{NodeID: "a.b"}, nil, time.Now()), succeededFacts(reportFindings())},
	} {
		t.Run(name, func(t *testing.T) {
			prober := &fakeProber{log: probeBlock(true, `[]`)}

			got := observerWithProber(prober).probeViews(context.Background(), tc.dep, tc.facts)

			assert.Nil(t, got)
			assert.Empty(t, prober.requests)
		})
	}
}

func TestProbeViews_AProbeThatCannotRunMarksEachViewNotProbed(t *testing.T) {
	for name, tc := range map[string]struct {
		log  string
		err  error
		want string
	}{
		"the probe fails":              {err: errors.New("deadline exceeded"), want: "not probed: deadline exceeded"},
		"the warehouse is unreachable": {log: probeBlock(false, `[]`), want: "not probed: warehouse_unreachable: connection refused"},
		"the probe prints nothing":     {want: "not probed: the probe printed no result"},
	} {
		t.Run(name, func(t *testing.T) {
			prober := &fakeProber{log: tc.log, err: tc.err}

			got := observerWithProber(prober).probeViews(context.Background(), seedDeployment(seedreload.ReportMode), succeededFacts(reportFindings()))

			assert.Equal(t, []seedreload.Probe{{Schema: "bi", Name: "fx_rates_report", OK: false, Error: tc.want}}, got)
		})
	}
}

// The probe is bounded by probeTimeout, whatever the prober does with its context.
func TestProbeViews_BoundsTheProbeByItsTimeout(t *testing.T) {
	var deadline time.Time
	prober := &fakeProber{onProbe: func(ctx context.Context) { deadline, _ = ctx.Deadline() }, log: probeBlock(true, `[]`)}
	before := time.Now()

	observerWithProber(prober).probeViews(context.Background(), seedDeployment(seedreload.ReportMode), succeededFacts(reportFindings()))

	assert.WithinDuration(t, before.Add(probeTimeout), deadline, 2*time.Second)
}

// seedBuildDeployment is a seed-build leg whose pod runs a dependents check in mode.
func seedBuildDeployment(mode seedreload.DependentsCheckMode) *model.Deployment {
	return model.NewSeedBuildDeployment(command.ValidationDeployTask{
		ReleaseID: "rel-1", NodeID: "analytics.seed_fx_rates_eur", JobName: "seedbuild-fx-rates", ProjectName: "analytics",
		SchemaName: "analytics", TableName: "seed_fx_rates_eur", NodeType: string(pkgmodel.NodeTypeDbtSeed),
		DependentsCheck: &seedreload.DependentsCheck{Mode: mode, Relation: "analytics.seed_fx_rates_eur"},
	}, nil, time.Now())
}

// The seed-build leg's pod runs its dependents check in report mode, so its findings
// are recorded and no block, whatever it names or reports, decides a reason.
func TestReadLogs_ASeedBuildReadsTheDependentsCheckFindingsAndSetsNoReason(t *testing.T) {
	dependents := `"checked":true,"dependents":[{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]`
	for name, block := range map[string]string{
		"a success that names unowned_dependents": dependentsCheckBlock("success", "unowned_dependents", dependents),
		"an error that names no reason":           dependentsCheckBlock("error", "", dependents),
		"an error that names a reason":            dependentsCheckBlock("error", "unowned_dependents", dependents),
	} {
		for _, mode := range []seedreload.DependentsCheckMode{seedreload.ReportMode, seedreload.CheckMode} {
			t.Run(name+" in "+string(mode), func(t *testing.T) {
				o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}})

				f := o.readLogs(context.Background(), seedBuildDeployment(mode))

				assert.Empty(t, f.Reason)
				require.NotNil(t, f.DependentsCheck)
				assert.True(t, f.DependentsCheck.Checked)
				assert.Equal(t, "bi.fx_rates_report", f.DependentsCheck.Outside()[0].Object())
				code := int32(0)
				f.ExitCode, f.JobSucceeded = &code, true
				assert.True(t, model.Classify(f).Succeeded, "the leg's result is the seed's own")
			})
		}
	}
}

// A seed-build leg whose request asked for no dependents check reads no dependents check log.
func TestReadLogs_ASeedBuildWithoutADependentsCheckReadsNoDependentsCheckLog(t *testing.T) {
	block := dependentsCheckBlock("success", "", `"checked":true`)
	o := observerWithLogs(t, &fakeLogs{containers: map[string]string{model.DependentsCheckContainer: block}})
	d := model.NewSeedBuildDeployment(command.ValidationDeployTask{ReleaseID: "r", NodeID: "n", JobName: "j", ProjectName: "s", SchemaName: "a", TableName: "b"}, nil, time.Now())

	f := o.readLogs(context.Background(), d)

	assert.Nil(t, f.DependentsCheck)
}

// "Nothing to do" in a log is dbt's word that its selector matched no node,
// which fails an attempt that exited 0, only for a node that is not Python: a
// Python task that prints those words as ordinary output succeeds. A
// production attempt and a validation leg each read the node type from their
// own command.
func TestReadLogs_NothingToDoFailsOnlyANodeThatIsNotPython(t *testing.T) {
	deployments := map[string]func(pkgmodel.NodeType) *model.Deployment{
		"production": func(nodeType pkgmodel.NodeType) *model.Deployment {
			return model.NewDeployment(command.DeployTask{NodeType: string(nodeType), ProjectName: "analytics", SchemaName: "public", TableName: "orders"}, nil, time.Now())
		},
		"validation": func(nodeType pkgmodel.NodeType) *model.Deployment {
			return model.NewValidationDeployment(command.ValidationDeployTask{NodeType: string(nodeType), ProjectName: "analytics", SchemaName: "public", TableName: "orders"}, nil, time.Now(), false)
		},
	}
	for _, nodeType := range []pkgmodel.NodeType{pkgmodel.NodeTypePythonNode, pkgmodel.NodeTypePythonCsv, pkgmodel.NodeTypePythonApi, pkgmodel.NodeTypeDbtModel} {
		for mode, deployment := range deployments {
			t.Run(string(nodeType)+"/"+mode, func(t *testing.T) {
				o := observerWithLogs(t, &fakeLogs{full: "Nothing to do with this diagnostic: processed 4 rows"})

				f := o.readLogs(context.Background(), deployment(nodeType))
				exit := int32(0)
				f.ExitCode = &exit

				verdict := model.Classify(f)
				if nodeType.IsPython() {
					assert.True(t, verdict.Succeeded)
				} else {
					assert.Equal(t, pkgmodel.FailureReasonDbtNothingToDo, verdict.Reason)
				}
			})
		}
	}
}

// A Job found missing adds job_missing to its attempt only when nothing
// recorded of the attempt explains how it ended: a deadline, a memory kill, an
// eviction, an exit code or a stop request keeps its own outcome, and only an
// attempt that would otherwise read as lost with its node becomes job_missing.
func TestEndedFacts_AddsJobMissingOnlyWhenNothingRecordedExplainsTheEnd(t *testing.T) {
	now := time.Now()
	exitCode := int32(1)
	for name, tc := range map[string]struct {
		facts   model.AttemptFacts
		want    pkgmodel.FailureReason
		stopped bool
	}{
		"nothing recorded":     {want: pkgmodel.FailureReasonJobMissing},
		"observed deadline":    {facts: model.AttemptFacts{JobFailureReason: "DeadlineExceeded"}, want: pkgmodel.FailureReasonDeadlineExceeded},
		"observed memory kill": {facts: model.AttemptFacts{TerminationReason: "OOMKilled"}, want: pkgmodel.FailureReasonOOMKilled},
		"observed eviction":    {facts: model.AttemptFacts{PodReason: "Evicted"}, want: pkgmodel.FailureReasonEvicted},
		"observed exit code":   {facts: model.AttemptFacts{ExitCode: &exitCode}, want: pkgmodel.FailureReasonExitCode},
		"requested stop":       {facts: model.AttemptFacts{StopRequestedAt: &now}, stopped: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := tc.facts
			endedFacts(func(next model.AttemptFacts) { f, _ = f.Merge(next) }, func() model.AttemptFacts { return f },
				model.JobObservation{}, model.JobObservation{}, model.AttemptFacts{},
				model.AttemptFacts{Reason: pkgmodel.FailureReasonJobMissing}, now)

			verdict := model.Classify(f)
			assert.Equal(t, tc.want, verdict.Reason)
			assert.Equal(t, tc.stopped, verdict.Stopped)
		})
	}
}

// A failed attempt reports its log's message, else what Kubernetes said; an
// image whose dbt base image is too old reports execution-controller's own
// message, which names the version to rebuild on, over the words continuo-dbt
// printed.
func TestErrorMessage_AnOutdatedBaseImageReportsTheVersionToRebuildOn(t *testing.T) {
	o := unitObserver(&fakeQueue{}, &fakeObserved{})
	o.cfg.ErrorMessageMaxLen = 4096

	assert.Equal(t, "dbt: Database Error", o.errorMessage(model.AttemptFacts{
		Reason: pkgmodel.FailureReasonExitCode, LogMessage: "dbt: Database Error", Message: "Error"}))
	assert.Equal(t, "the image's continuo-dbt is older than this task needs (continuo-dbt does not understand its arguments (...)); "+
		"rebuild the image on continuo-dbt-base v0.26.0 or later, or copy /usr/local/bin/continuo-dbt from that image into it",
		o.errorMessage(model.AttemptFacts{Reason: pkgmodel.FailureReasonDbtBaseImageOutdated,
			LogMessage: "continuo-dbt: continuo-dbt does not understand its arguments (...)",
			Message:    "dbt_base_image_outdated: continuo-dbt does not understand its arguments (...)"}))
}
