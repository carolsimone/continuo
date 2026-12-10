package model

import (
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

// The design's table of what a dispatch leads to: only a dispatch run-controller still
// knows as dispatched, with neither a record nor a Job of the attempt, creates
// the attempt.
func TestDecideDispatch(t *testing.T) {
	cases := []struct {
		name             string
		held, later, job bool
		problem          pkgmodel.FailureReason
		known            pkgmodel.AttemptStatus
		want             DispatchAction
	}{
		{"its record is held", true, false, false, "", pkgmodel.AttemptStatusRunning, ResendReport},
		{"its record is held, whatever else", true, true, true, pkgmodel.FailureReasonMalformedDispatch, pkgmodel.AttemptStatusDispatched, ResendReport},
		{"a later attempt is held", false, true, false, "", pkgmodel.AttemptStatusDispatched, IgnoreOlder},
		{"the dispatch cannot run", false, false, false, pkgmodel.FailureReasonInvalidNodeType, pkgmodel.AttemptStatusDispatched, RefuseInvalid},
		{"its Job exists", false, false, true, "", pkgmodel.AttemptStatusRunning, AdoptJob},
		{"a new dispatch", false, false, false, "", pkgmodel.AttemptStatusDispatched, CreateAttempt},
		{"a question about a queued attempt it lost", false, false, false, "", pkgmodel.AttemptStatusQueued, ReportLost},
		{"a question about a running attempt it lost", false, false, false, "", pkgmodel.AttemptStatusRunning, ReportLost},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, DecideDispatch(c.held, c.later, c.problem, "", c.job, false, c.known), c.name)
	}
}

// An acknowledged attempt with neither a record nor a Job, but with a pod of
// it that has not finished (its Job was deleted with orphan propagation), is
// not reported lost: the pod may still write the table. Nothing is decided
// until the pod is gone, and an attempt with a record or a Job is decided as
// before.
func TestDecideDispatch_AnUnfinishedPodIsAwaitedNotReportedLost(t *testing.T) {
	for _, known := range []pkgmodel.AttemptStatus{pkgmodel.AttemptStatusQueued, pkgmodel.AttemptStatusRunning} {
		assert.Equal(t, AwaitUnfinishedPod, DecideDispatch(false, false, "", "", false, true, known), known)
		assert.Equal(t, ReportLost, DecideDispatch(false, false, "", "", false, false, known), known)
	}
	assert.Equal(t, ResendReport, DecideDispatch(true, false, "", "", false, true, pkgmodel.AttemptStatusRunning))
	assert.Equal(t, AdoptJob, DecideDispatch(false, false, "", "", true, true, pkgmodel.AttemptStatusRunning))
	assert.Equal(t, CreateAttempt, DecideDispatch(false, false, "", "", false, true, pkgmodel.AttemptStatusDispatched))
}

// A refusal that depends on the dbt-commands configuration (a full refresh
// command the block no longer defines) only stops a Job from being created:
// a Job of the attempt, or a pod of it that has not finished, may have been
// made under a configuration that defined the command, so it is adopted or
// awaited first. A problem of the command itself still wins over a Job, since
// that command could never have made one.
func TestDecideDispatch_AConfigRefusalNeverPreemptsAJobOrAPod(t *testing.T) {
	refusal := pkgmodel.FailureReasonFullRefreshUndefined
	cases := []struct {
		name     string
		problem  pkgmodel.FailureReason
		job, pod bool
		known    pkgmodel.AttemptStatus
		want     DispatchAction
	}{
		{"its Job exists", "", true, false, pkgmodel.AttemptStatusDispatched, AdoptJob},
		{"its Job exists, acknowledged", "", true, false, pkgmodel.AttemptStatusRunning, AdoptJob},
		{"a pod of it has not finished", "", false, true, pkgmodel.AttemptStatusDispatched, AwaitUnfinishedPod},
		{"a pod of it has not finished, acknowledged", "", false, true, pkgmodel.AttemptStatusRunning, AwaitUnfinishedPod},
		{"nothing of it runs", "", false, false, pkgmodel.AttemptStatusDispatched, RefuseInvalid},
		{"nothing of an acknowledged attempt runs", "", false, false, pkgmodel.AttemptStatusRunning, ReportLost},
		{"the command cannot run and its Job exists", pkgmodel.FailureReasonMalformedDispatch, true, true, pkgmodel.AttemptStatusDispatched, RefuseInvalid},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, DecideDispatch(false, false, c.problem, refusal, c.job, c.pod, c.known), c.name)
	}
	assert.Equal(t, ResendReport, DecideDispatch(true, false, "", refusal, false, false, pkgmodel.AttemptStatusDispatched))
	assert.Equal(t, IgnoreOlder, DecideDispatch(false, true, "", refusal, false, false, pkgmodel.AttemptStatusDispatched))
}

// An attempt of a fenced run with no record never starts: its Job, when one
// exists, is stopped; with no Job but a pod of it that has not finished,
// nothing is decided until the pod is gone; with neither, the attempt is
// stored stopped.
func TestDecideFenced(t *testing.T) {
	cases := []struct {
		name          string
		job, podAlive bool
		want          FencedAction
	}{
		{"its Job exists", true, false, StopAdopted},
		{"its Job exists with a pod running", true, true, StopAdopted},
		{"no Job, but a pod of it has not finished", false, true, AwaitFencedPod},
		{"neither a Job nor a pod", false, false, StoreStopped},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, DecideFenced(c.job, c.podAlive), c.name)
	}
}

func validDispatch() command.DeployTask {
	return command.DeployTask{TaskID: uuid.NewString(), RunID: uuid.NewString(), NodeType: "dbt-model",
		JobName: "svc-sch-tbl-7f3e1a2b", ImageTag: "v1", Operation: "run", TimeoutSeconds: 3600}
}

// Every field that stops a dispatch from running names its reason.
func TestDispatchProblem(t *testing.T) {
	reason, _ := DispatchProblem(validDispatch(), pkgmodel.AttemptStatusDispatched)
	assert.Empty(t, reason, "a valid dispatch")
	for name, c := range map[string]struct {
		edit  func(*command.DeployTask)
		known pkgmodel.AttemptStatus
		want  pkgmodel.FailureReason
	}{
		"undeclared node type": {func(c *command.DeployTask) { c.NodeType = "dbt-macro" }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonInvalidNodeType},
		"unknown known status": {func(*command.DeployTask) {}, "lost", pkgmodel.FailureReasonMalformedDispatch},
		"no job name":          {func(c *command.DeployTask) { c.JobName = "" }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonMalformedDispatch},
		"a job name too long":  {func(c *command.DeployTask) { c.JobName = string(make([]byte, 64)) }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonMalformedDispatch},
		"no image":             {func(c *command.DeployTask) { c.ImageTag = "" }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonMalformedDispatch},
		"a malformed digest":   {func(c *command.DeployTask) { c.ImageDigest = "sha256:abc" }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonMalformedDispatch},
		"no timeout":           {func(c *command.DeployTask) { c.TimeoutSeconds = 0 }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonMalformedDispatch},
		"unknown operation":    {func(c *command.DeployTask) { c.Operation = "seed_everything" }, pkgmodel.AttemptStatusDispatched, pkgmodel.FailureReasonMalformedDispatch},
	} {
		cmd := validDispatch()
		c.edit(&cmd)
		reason, message := DispatchProblem(cmd, c.known)
		assert.Equal(t, c.want, reason, name)
		assert.NotEmpty(t, message, name)
	}
}

// A dispatch whose image has a digest runs.
func TestDispatchProblem_AcceptsAnImageDigest(t *testing.T) {
	cmd := validDispatch()
	cmd.ImageDigest = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
	assert.Empty(t, reason, message)
}

// An unknown-external node is a table nothing builds, so a dispatch that names one is
// refused with the invalid-node-type reason and a message that says the type is
// never run, whatever else the dispatch carries.
func TestDispatchProblem_RefusesAnUnknownExternalNode(t *testing.T) {
	cmd := validDispatch()
	cmd.NodeType = string(pkgmodel.NodeTypeUnknownExternal)
	for _, op := range []pkgmodel.Operation{
		pkgmodel.OperationRun, pkgmodel.OperationTest, pkgmodel.OperationBuild, pkgmodel.OperationFullRefresh,
	} {
		cmd.Operation = string(op)
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Equal(t, pkgmodel.FailureReasonInvalidNodeType, reason, "operation %q", op)
		assert.Contains(t, message, "never run", "operation %q", op)
		assert.Contains(t, message, "unknown-external", "operation %q", op)
	}
}

// A job_name the Kubernetes API cannot read as a Job name (and so as a label
// selector value) is refused up front: every live read of it would fail, and
// the attempt would never end. The reason names the field.
func TestDispatchProblemRefusesAJobNameKubernetesCannotRead(t *testing.T) {
	for name, jobName := range map[string]string{
		"upper case":          "Svc-sch-tbl-7f3e1a2b",
		"underscore":          "svc_sch-tbl-7f3e1a2b",
		"slash":               "svc/sch-tbl-7f3e1a2b",
		"percent sign":        "svc%sch-tbl-7f3e1a2b",
		"dot":                 "svc.sch-tbl-7f3e1a2b",
		"space":               "svc sch-tbl-7f3e1a2b",
		"leading dash":        "-svc-sch-tbl-7f3e1a2b",
		"trailing dash":       "svc-sch-tbl-7f3e1a2b-",
		"a dash alone":        "-",
		"non-ASCII letter":    "svc-sch-tbl-7f3e1a2é",
		"64 valid characters": strings.Repeat("a", 64),
	} {
		cmd := validDispatch()
		cmd.JobName = jobName
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Equal(t, pkgmodel.FailureReasonMalformedDispatch, reason, name)
		assert.Contains(t, message, "job_name", name)
	}

	cmd := validDispatch()
	cmd.JobName = ""
	reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
	assert.Equal(t, pkgmodel.FailureReasonMalformedDispatch, reason, "no job name")
	assert.Contains(t, message, "job_name", "no job name")
}

// Every name run-controller gives an attempt (pkg/domain.ComputeJobName: a
// DNS-1123 label of at most 63 characters, with the -r{attempt} suffix after
// the first attempt) is accepted. The names are those the function returns for
// service-1 / analytics / int_customer_orders_aggregated_daily and
// service-1 / analytics / orders in run 3f2a9c1e-..., at the attempts shown.
func TestDispatchProblemAcceptsTheJobNamesRunControllerComputes(t *testing.T) {
	for name, jobName := range map[string]string{
		"a short name":                       "service-1-analytics-orders-3f2a9c1e",
		"a short retry":                      "service-1-analytics-orders-3f2a9c1e-r1",
		"a retry from attempt 10":            "service-1-analytics-orders-3f2a9c1e-r10",
		"a cut first attempt, 63 characters": "service-1-analytics-int-customer-orders-aggrega-3c1270-3f2a9c1e",
		"a cut retry, 63 characters":         "service-1-analytics-int-customer-orders-aggr-3c1270-3f2a9c1e-r1",
		"a cut retry from attempt 10":        "service-1-analytics-int-customer-orders-agg-3c1270-3f2a9c1e-r10",
		"a single character":                 "a",
		"63 characters":                      strings.Repeat("a", 63),
	} {
		cmd := validDispatch()
		cmd.JobName = jobName
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Empty(t, reason, "%s: %s", name, message)
	}
}

// A rebuilt record holds Job capacity and is starting; a refused one has ended
// failed with its reason, so a repeated dispatch is answered from it.
func TestNewAdoptedAndRefusedDeployments(t *testing.T) {
	now := time.Date(2026, 10, 22, 9, 0, 0, 0, time.UTC)
	adopted := NewAdoptedDeployment(validDispatch(), nil, now)
	assert.Equal(t, StatusStarting, adopted.Status())
	assert.True(t, adopted.Status().InFlight())
	assert.Equal(t, &now, adopted.DeployedAt())

	refused := NewRefusedDeployment(validDispatch(), nil, pkgmodel.FailureReasonAttemptLost, "lost", now)
	assert.Equal(t, StatusFailed, refused.Status())
	assert.Equal(t, "failed", refused.Outcome())
	assert.Equal(t, pkgmodel.FailureReasonAttemptLost, refused.Facts().Reason)
	r := refused.ReportOf(pkgmodel.AttemptStatusFailed, "lost")
	assert.Equal(t, pkgmodel.FailureReasonAttemptLost, r.FailureReason)
}

// seedDispatch is a dispatch of a seed load that creates its table again, with the
// check-mode dependents check run-controller asks for on a schema_bound warehouse.
func seedDispatch() command.DeployTask {
	cmd := validDispatch()
	cmd.NodeType = string(pkgmodel.NodeTypeDbtSeed)
	cmd.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}}
	return cmd
}

// A dependents check runs only before a seed's load, in a mode and for a family the
// runner knows, against a relation that names a schema and a table; any other
// dependents check cannot run and is refused as malformed.
func TestDispatchProblem_ADependentsCheckMustFitASeed(t *testing.T) {
	reason, message := DispatchProblem(seedDispatch(), pkgmodel.AttemptStatusDispatched)
	assert.Empty(t, reason, message)
	report := seedDispatch()
	report.DependentsCheck.Mode, report.DependentsCheck.Family = seedreload.ReportMode, warehouse.LateBinding
	reason, message = DispatchProblem(report, pkgmodel.AttemptStatusDispatched)
	assert.Empty(t, reason, message)

	for name, edit := range map[string]func(*command.DeployTask){
		"a model":                 func(c *command.DeployTask) { c.NodeType = string(pkgmodel.NodeTypeDbtModel) },
		"a snapshot":              func(c *command.DeployTask) { c.NodeType = string(pkgmodel.NodeTypeDbtSnapshot) },
		"an unknown mode":         func(c *command.DeployTask) { c.DependentsCheck.Mode = "warn" },
		"no mode":                 func(c *command.DeployTask) { c.DependentsCheck.Mode = "" },
		"an unknown family":       func(c *command.DeployTask) { c.DependentsCheck.Family = "snowflake" },
		"no family":               func(c *command.DeployTask) { c.DependentsCheck.Family = "" },
		"a relation of no dot":    func(c *command.DeployTask) { c.DependentsCheck.Relation = "seed_fx_rates_eur" },
		"a relation of no schema": func(c *command.DeployTask) { c.DependentsCheck.Relation = ".seed" },
		"a relation of no name":   func(c *command.DeployTask) { c.DependentsCheck.Relation = "analytics." },
		"no relation":             func(c *command.DeployTask) { c.DependentsCheck.Relation = "" },
	} {
		cmd := seedDispatch()
		edit(&cmd)
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Equal(t, pkgmodel.FailureReasonMalformedDispatch, reason, name)
		assert.Contains(t, message, "dependents_check", name)
	}
}

// A full refresh whose dbt-commands block defines no command names the
// command the block lacks: seed_full_refresh for a seed, full_refresh for a
// model.
func TestFullRefreshUndefined(t *testing.T) {
	reason, message := FullRefreshUndefined(pkgmodel.NodeTypeDbtSeed, "projects.finance")
	assert.Equal(t, pkgmodel.FailureReasonSeedFullRefreshUndefined, reason)
	assert.Equal(t, "dbt-commands projects.finance defines no seed_full_refresh command", message)
	reason, message = FullRefreshUndefined(pkgmodel.NodeTypeDbtModel, "default")
	assert.Equal(t, pkgmodel.FailureReasonFullRefreshUndefined, reason)
	assert.Equal(t, "dbt-commands default defines no full_refresh command", message)
}

// Only a seed's load can override the seed's full refresh setting: the mark on
// any other node is refused as malformed before any Job.
func TestDispatchProblem_TheOverrideOfTheFullRefreshSettingMustBeOnASeed(t *testing.T) {
	cmd := seedDispatch()
	cmd.OverridesFullRefreshSetting = true
	reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
	assert.Empty(t, reason, message)

	for _, nodeType := range []pkgmodel.NodeType{pkgmodel.NodeTypeDbtModel, pkgmodel.NodeTypeDbtSnapshot, pkgmodel.NodeTypePythonNode} {
		cmd := validDispatch()
		cmd.NodeType = string(nodeType)
		cmd.OverridesFullRefreshSetting = true
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Equal(t, pkgmodel.FailureReasonMalformedDispatch, reason, nodeType)
		assert.Contains(t, message, "overrides_full_refresh_setting", nodeType)
	}
}

// A load that overrides the seed's full refresh setting drops the table, so
// its dispatch always carries the dependents check, whose relation is the one
// the full refresh macro matches; the mark without one is malformed.
func TestDispatchProblem_TheOverrideNeedsADependentsCheck(t *testing.T) {
	cmd := seedDispatch()
	cmd.OverridesFullRefreshSetting = true
	cmd.DependentsCheck = nil
	reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
	assert.Equal(t, pkgmodel.FailureReasonMalformedDispatch, reason)
	assert.Contains(t, message, "overrides_full_refresh_setting without a dependents_check")
}

// The override runs the plain seed command, so its dispatch names the run
// operation, in its empty wire form or as "run"; any other operation is
// malformed.
func TestDispatchProblem_TheOverrideRunsTheRunOperation(t *testing.T) {
	for _, op := range []string{"", "run"} {
		cmd := seedDispatch()
		cmd.OverridesFullRefreshSetting = true
		cmd.Operation = op
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Empty(t, reason, "%q: %s", op, message)
	}
	for _, op := range []pkgmodel.Operation{pkgmodel.OperationFullRefresh, pkgmodel.OperationBuild, pkgmodel.OperationTest} {
		cmd := seedDispatch()
		cmd.OverridesFullRefreshSetting = true
		cmd.Operation = string(op)
		reason, message := DispatchProblem(cmd, pkgmodel.AttemptStatusDispatched)
		assert.Equal(t, pkgmodel.FailureReasonMalformedDispatch, reason, op)
		assert.Contains(t, message, "which is not run", op)
	}
}

// On an install that gives seed tasks the seed load macro (a Trino warehouse),
// every operation that loads a seed gets it: run, a full refresh and build.
// A test loads nothing and no other node is a seed, so neither gets it, and
// no task gets it on an install that gives none.
func TestMarkSeedLoadMacro_MarksEveryTaskThatLoadsASeed(t *testing.T) {
	for _, op := range []string{"", "run", string(pkgmodel.OperationFullRefresh), string(pkgmodel.OperationBuild)} {
		cmd := seedDispatch()
		cmd.Operation = op
		assert.True(t, MarkSeedLoadMacro(cmd, true).SeedLoadMacro, "%q", op)
		assert.False(t, MarkSeedLoadMacro(cmd, false).SeedLoadMacro, "%q on an install without the macro", op)
	}

	test := seedDispatch()
	test.Operation = string(pkgmodel.OperationTest)
	assert.False(t, MarkSeedLoadMacro(test, true).SeedLoadMacro, "a test loads nothing")

	for _, nodeType := range []pkgmodel.NodeType{pkgmodel.NodeTypeDbtModel, pkgmodel.NodeTypeDbtSnapshot, pkgmodel.NodeTypePythonNode} {
		cmd := validDispatch()
		cmd.NodeType = string(nodeType)
		assert.False(t, MarkSeedLoadMacro(cmd, true).SeedLoadMacro, nodeType)
	}

	marked := seedDispatch()
	marked.SeedLoadMacro = true
	assert.False(t, MarkSeedLoadMacro(marked, false).SeedLoadMacro, "the install decides, not what the command held")
}
