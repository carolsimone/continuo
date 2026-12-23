package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/stretchr/testify/assert"
)

func at(sec int) *time.Time {
	t := time.Date(2026, 10, 20, 23, 1, 0, 0, time.UTC).Add(time.Duration(sec) * time.Second)
	return &t
}

func code(c int32) *int32 { return &c }

func TestAttemptFacts_MergeAddsWhatIsNewAndKeepsWhatIsKnown(t *testing.T) {
	known := model.AttemptFacts{StartedAt: at(4), LogKey: "logs/a.log"}

	merged, changed := known.Merge(model.AttemptFacts{
		StartedAt: at(9), FinishedAt: at(31), ExitCode: code(137), TerminationReason: "OOMKilled",
		LogKey: "logs/b.log", Reason: pkgmodel.FailureReasonOOMKilled,
	})

	assert.True(t, changed)
	assert.Equal(t, at(4), merged.StartedAt, "a known start is never replaced")
	assert.Equal(t, "logs/a.log", merged.LogKey, "a known log key is never replaced")
	assert.Equal(t, at(31), merged.FinishedAt)
	assert.Equal(t, code(137), merged.ExitCode)
	assert.Equal(t, "OOMKilled", merged.TerminationReason)
	assert.Equal(t, pkgmodel.FailureReasonOOMKilled, merged.Reason)
	assert.Equal(t, pkgmodel.FailureClassResource, merged.Class())
}

func TestAttemptFacts_MergeOfNothingNewReportsNoChange(t *testing.T) {
	known := model.AttemptFacts{StartedAt: at(4), JobSucceeded: true, NothingToDo: true}
	merged, changed := known.Merge(model.AttemptFacts{StartedAt: at(5)})
	assert.False(t, changed)
	assert.Equal(t, known, merged)
}

func TestAttemptFacts_ATrueFlagStaysTrue(t *testing.T) {
	merged, changed := model.AttemptFacts{}.Merge(model.AttemptFacts{JobSucceeded: true, NothingToDo: true})
	assert.True(t, changed)
	merged, changed = merged.Merge(model.AttemptFacts{})
	assert.False(t, changed)
	assert.True(t, merged.JobSucceeded)
	assert.True(t, merged.NothingToDo)
}

func TestAttemptFacts_AStopRequestIsKeptOnceMade(t *testing.T) {
	merged, changed := model.AttemptFacts{}.Merge(model.AttemptFacts{StopRequestedAt: at(5)})
	assert.True(t, changed)
	assert.Equal(t, at(5), merged.StopRequestedAt)
	merged, changed = merged.Merge(model.AttemptFacts{StopRequestedAt: at(9)})
	assert.False(t, changed)
	assert.Equal(t, at(5), merged.StopRequestedAt, "the first stop request stands")
}

// The pod's name, its machine and since when it has it are of one pod: the
// name of a pod that waits for a machine gives way to the pod that got one, and
// that pod's three facts stand from then on.
func TestAttemptFacts_ThePodThatGotAMachineStands(t *testing.T) {
	named, changed := model.AttemptFacts{JobCreatedAt: at(1)}.Merge(model.AttemptFacts{JobCreatedAt: at(2), PodName: "job-1-a"})
	assert.True(t, changed)
	assert.Equal(t, model.AttemptFacts{JobCreatedAt: at(1), PodName: "job-1-a"}, named)

	placed, changed := named.Merge(model.AttemptFacts{PodName: "job-1-b", MachineName: "machine-1", PodHasMachineAt: at(3)})
	assert.True(t, changed)
	want := model.AttemptFacts{JobCreatedAt: at(1), PodName: "job-1-b", MachineName: "machine-1", PodHasMachineAt: at(3)}
	assert.Equal(t, want, placed)

	later, changed := placed.Merge(model.AttemptFacts{PodName: "job-1-c", MachineName: "machine-2", PodHasMachineAt: at(9)})
	assert.False(t, changed)
	assert.Equal(t, want, later)
}

// A worker that has not measured its clock tells the machine without since
// when the pod has it. The moment it tells later is added when it is the same
// pod's, and left out when it is another's.
func TestAttemptFacts_AMomentToldAfterItsMachineIsTheSamePods(t *testing.T) {
	untimed := model.AttemptFacts{PodName: "job-1-a", MachineName: "machine-1"}

	timed, changed := untimed.Merge(model.AttemptFacts{PodName: "job-1-a", MachineName: "machine-1", PodHasMachineAt: at(3)})
	assert.True(t, changed)
	assert.Equal(t, at(3), timed.PodHasMachineAt)

	others, changed := untimed.Merge(model.AttemptFacts{PodName: "job-1-b", MachineName: "machine-2", PodHasMachineAt: at(3)})
	assert.False(t, changed)
	assert.Equal(t, untimed, others)
}

func TestAttemptFacts_MergeKeepsTheFirstFindings(t *testing.T) {
	first := &seedreload.Findings{DropSemantics: "cascade", Completeness: "exact", Checked: true,
		Dependents: []seedreload.Dependent{{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1}}}
	second := &seedreload.Findings{DropSemantics: "restrict", Completeness: "best_effort"}

	merged, changed := model.AttemptFacts{}.Merge(model.AttemptFacts{DependentsCheck: first})
	assert.True(t, changed)
	assert.Same(t, first, merged.DependentsCheck)

	merged, changed = merged.Merge(model.AttemptFacts{DependentsCheck: second})
	assert.False(t, changed)
	assert.Same(t, first, merged.DependentsCheck, "the first findings stand")
}
