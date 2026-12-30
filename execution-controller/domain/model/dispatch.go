package model

import (
	"fmt"
	"regexp"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// DispatchAction is what execution-controller does with one dispatch of an
// attempt.
type DispatchAction int

const (
	// ResendReport: the attempt is accepted already; its last report is sent
	// again.
	ResendReport DispatchAction = iota + 1
	// IgnoreOlder: a later attempt of the task is accepted, so this one is
	// never created.
	IgnoreOlder
	// RefuseInvalid: the dispatch cannot run; the attempt is recorded failed
	// with the problem's reason.
	RefuseInvalid
	// CreateAttempt: the dispatch is new; the attempt is queued for its Job.
	CreateAttempt
	// ClaimFromWorker: run-controller knows the attempt as acknowledged, yet
	// no record of it is held; the tenant's worker, which runs every Job, is
	// asked what it holds of the attempt.
	ClaimFromWorker
)

// DecideDispatch decides what a dispatch leads to, from whether the attempt's
// record is held, whether a later attempt's is, the problem (if any) of the
// command itself, the refusal (if any) the current dbt-commands configuration
// gives it, and run-controller's known status. Only a dispatch run-controller
// still knows as dispatched creates an attempt: an acknowledged attempt is
// never run again because of a question, and one with no record is claimed
// from the tenant's worker. A problem of the command refuses the dispatch
// whatever run-controller knows, since such a command never made a Job. A
// configuration refusal (a full refresh command the block no longer defines)
// refuses only a dispatch run-controller knows as dispatched: with no record,
// no Run of the attempt was ever written, so no Job of it exists, while an
// acknowledged attempt may run on the worker, made while the configuration
// defined the command.
func DecideDispatch(held, laterHeld bool, problem, configRefusal pkgmodel.FailureReason,
	knownStatus pkgmodel.AttemptStatus) DispatchAction {
	switch {
	case held:
		return ResendReport
	case laterHeld:
		return IgnoreOlder
	case problem != "":
		return RefuseInvalid
	case knownStatus == pkgmodel.AttemptStatusDispatched && configRefusal == "":
		return CreateAttempt
	case knownStatus == pkgmodel.AttemptStatusDispatched:
		return RefuseInvalid
	}
	return ClaimFromWorker
}

// Acknowledged reports whether run-controller knows an attempt in
// knownStatus as acknowledged by execution-controller: queued or running.
func Acknowledged(knownStatus pkgmodel.AttemptStatus) bool {
	return knownStatus == pkgmodel.AttemptStatusQueued || knownStatus == pkgmodel.AttemptStatusRunning
}

// maxJobNameLen is the longest name of the Job the worker creates: Kubernetes
// copies it into a label value, which holds at most 63 characters.
const maxJobNameLen = 63

// jobNamePattern is a DNS-1123 label: lowercase alphanumerics and hyphens,
// starting and ending alphanumeric. It is the form of every job_name run-controller
// computes, and the only one the worker can name a Job by and find it by
// again.
var jobNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// DispatchProblem returns the reason and message of what stops cmd, the
// command of a dispatch run-controller knows in knownStatus (dispatched, queued or
// running; any other value cannot run), from running; an empty
// reason when nothing does. An unknown-external node type stops it too: a table no node
// builds is never run. A job_name that is not a DNS-1123 label of 1 to 63
// characters stops it: the worker could never create a Job of that name. An image_digest that is not one stops
// it: no image has that name. An asked memory or CPU below 0 stops it: no node
// asks for one. So does a number of memory kills below 0. The override of a seed's full refresh
// setting stops it on any node but a seed, on a seed without a dependents
// check, which every full refresh of a seed carries, and on any operation
// but run, since the override runs the plain seed command. A dependents check stops it unless it is
// on a seed, in check or report mode, for a known warehouse family, against a
// relation of a schema and a table. The Job itself may still be refused when
// it is built (deploy.ErrMalformedDispatch).
func DispatchProblem(cmd command.DeployTask, knownStatus pkgmodel.AttemptStatus) (pkgmodel.FailureReason, string) {
	nodeType, err := pkgmodel.ParseNodeType(cmd.NodeType)
	if err != nil {
		return pkgmodel.FailureReasonInvalidNodeType, err.Error()
	}
	if nodeType.IsExternal() {
		return pkgmodel.FailureReasonInvalidNodeType, fmt.Sprintf("node type %q is never run", nodeType)
	}
	problem := ""
	digestErr := pkgmodel.ValidateImageDigest(cmd.ImageDigest)
	switch {
	case knownStatus != pkgmodel.AttemptStatusDispatched && !Acknowledged(knownStatus):
		problem = fmt.Sprintf("known_status %q is not dispatched, queued or running", knownStatus)
	case len(cmd.JobName) > maxJobNameLen || !jobNamePattern.MatchString(cmd.JobName):
		problem = fmt.Sprintf("job_name %q is not a Kubernetes name: 1 to %d lowercase letters, digits or dashes, starting and ending with a letter or digit",
			cmd.JobName, maxJobNameLen)
	case cmd.ImageTag == "":
		problem = "image_tag is empty"
	case digestErr != nil:
		problem = digestErr.Error()
	case cmd.TimeoutSeconds < 1:
		problem = fmt.Sprintf("timeout_seconds %d is below 1", cmd.TimeoutSeconds)
	case cmd.Asked.BelowZero():
		problem = fmt.Sprintf("memory_bytes %d or cpu_millicores %d is below 0", cmd.Asked.MemoryBytes, cmd.Asked.CPUMillicores)
	case cmd.MemoryKills < 0:
		problem = fmt.Sprintf("memory_kills %d is below 0", cmd.MemoryKills)
	case cmd.OverridesFullRefreshSetting && nodeType != pkgmodel.NodeTypeDbtSeed:
		problem = fmt.Sprintf("overrides_full_refresh_setting on node type %q, which is not %q", nodeType, pkgmodel.NodeTypeDbtSeed)
	case cmd.OverridesFullRefreshSetting && cmd.DependentsCheck == nil:
		problem = "overrides_full_refresh_setting without a dependents_check, whose relation names the seed whose table dbt drops"
	case cmd.OverridesFullRefreshSetting && !isRunOperation(cmd.Operation):
		problem = fmt.Sprintf("overrides_full_refresh_setting on operation %q, which is not run: the override runs the plain seed command", cmd.Operation)
	case cmd.DependentsCheck != nil:
		problem = dependentsCheckProblem(nodeType, cmd.DependentsCheck)
	}
	if problem == "" {
		if _, err := pkgmodel.ParseOperation(cmd.Operation); err != nil {
			problem = err.Error()
		}
	}
	if problem != "" {
		return pkgmodel.FailureReasonMalformedDispatch, problem
	}
	return "", ""
}

// NewStoppedDeployment records an attempt dispatched after it was asked to
// stop: done at once with the outcome stopped and no Job, so a repeated
// dispatch finds it and is answered with its report.
func NewStoppedDeployment(cmd command.DeployTask, msgProcID *uuid.UUID, now time.Time) *Deployment {
	d := NewDeployment(cmd, msgProcID, now)
	d.status = StatusDone
	d.outcome = OutcomeStopped
	d.outcomeAt = &now
	d.recordStopRequest(now)
	return d
}

// NewRefusedDeployment records an attempt that cannot run as dispatched:
// failed at once with reason and message, its outcome recorded, so a repeated
// dispatch finds it and is answered with its report.
func NewRefusedDeployment(cmd command.DeployTask, msgProcID *uuid.UUID, reason pkgmodel.FailureReason, message string, now time.Time) *Deployment {
	d := NewDeployment(cmd, msgProcID, now)
	d.status = StatusFailed
	d.setError(message)
	d.outcome = "failed"
	d.outcomeAt = &now
	d.facts, _ = d.facts.Merge(AttemptFacts{Reason: reason, Message: message})
	return d
}

// MarkSeedLoadMacro returns cmd marked for the seed load macro when the
// install gives it to seed tasks (installed, a Trino warehouse) and cmd loads a
// seed: a dbt seed's task of any operation but test, which loads nothing.
// Every other command is returned unmarked, whatever it held.
func MarkSeedLoadMacro(cmd command.DeployTask, installed bool) command.DeployTask {
	op, err := pkgmodel.ParseOperation(cmd.Operation)
	cmd.SeedLoadMacro = installed && err == nil && op != pkgmodel.OperationTest &&
		pkgmodel.NodeType(cmd.NodeType) == pkgmodel.NodeTypeDbtSeed
	return cmd
}

// isRunOperation reports whether op names the run operation, in its empty
// wire form or by its declared name.
func isRunOperation(op string) bool {
	parsed, err := pkgmodel.ParseOperation(op)
	return err == nil && parsed == pkgmodel.OperationRun
}
