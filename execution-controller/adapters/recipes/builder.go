// Package recipes writes the recipe (pkg/recipe) of every Job the worker runs
// for execution-controller: a task's attempt (task.go), a release check leg's
// (leg.go, compile.go) and a schema Job's or a dependents drop's
// (worker_job.go). Each builder lays out the Job's containers, scratch folders
// and files as the recipe holds them, and reaches no cluster: the worker turns
// the recipe into its Job.
package recipes

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Builder writes the recipes of the Jobs the worker runs. It holds the dbt
// command dialect of every project and the Jobs' time limits, so those stay
// out of the domain and application layers.
type Builder struct {
	commands ports.CommandResolver
	timeouts Timeouts
	// engine is the install's warehouse engine, whose empty seed load
	// continuo-dbt runs in a release check's seed build (--empty-seed).
	engine string
}

var (
	_ ports.RecipeBuilder     = (*Builder)(nil)
	_ ports.WorkerJobRecipes  = (*Builder)(nil)
	_ ports.JobDeadlineBounds = (*Builder)(nil)
)

// Timeouts are the install's settings the time limits of a Job come from:
// Machine is how long a Job may wait for a machine
// (JOB_MACHINE_TIMEOUT_SECONDS), Start how long its pod may then take to start
// a container (JOB_START_TIMEOUT_SECONDS), and Leg how long the container of a
// release check leg may run (TASK_TIMEOUT_SECONDS).
type Timeouts struct {
	Machine, Start, Leg time.Duration
}

// New returns a Builder whose recipes run each project's dbt commands as
// commands resolves them and give their Jobs the time limits timeouts sets
// (limitsOf). A release check's seed build loads its seed with no rows the way
// of engine, the install's warehouse engine.
func New(commands ports.CommandResolver, timeouts Timeouts, engine string) *Builder {
	return &Builder{commands: commands, timeouts: timeouts, engine: engine}
}

// JobDeadlineBound is the longest a Job of mode can exist under any setting
// execution-controller accepts: the wait for a machine and the deadline of a
// recipe written under the longest machine timeout
// (pkgconfig.MaxJobMachineTimeout), start timeout
// (pkgconfig.MaxJobStartTimeout) and leg timeout (pkgconfig.MaxTaskTimeout),
// and taskTimeout, a task's attempt's own timeout as its dispatch carried it.
// It is zero, no known bound, for a task's attempt with no timeout and for any
// other mode.
func (b *Builder) JobDeadlineBound(mode model.Mode, taskTimeout time.Duration) time.Duration {
	l := limitsOf(mode, Timeouts{Machine: pkgconfig.MaxJobMachineTimeout, Start: pkgconfig.MaxJobStartTimeout, Leg: pkgconfig.MaxTaskTimeout}, taskTimeout)
	if l.deadline <= 0 {
		return 0
	}
	return l.machine + l.deadline
}

// jobLimits are the time limits of one Job as its recipe carries them
// (recipe.Job): how long it may wait for a machine, how long its pod may then
// take to start, and how long the pod may exist, its start included.
type jobLimits struct {
	machine, start, deadline time.Duration
}

// limitsOf are the time limits of a Job of mode under the settings t: the
// machine timeout, the start timeout and, as the deadline, the start timeout
// plus how long the Job's container may run, which is taskTimeout for a task's
// attempt, the leg timeout for a release check leg and schemaJobRunTime for a
// schema Job. A dependents drop has dropStartTimeout and dropDeadline instead,
// with no machine timeout, so both include its wait for a machine. A task's
// attempt with no timeout, and any other mode, has no deadline.
func limitsOf(mode model.Mode, t Timeouts, taskTimeout time.Duration) jobLimits {
	runs := time.Duration(0)
	switch {
	case mode == model.ModeDependentsDrop:
		return jobLimits{start: dropStartTimeout, deadline: dropDeadline}
	case mode == model.ModeProduction:
		runs = taskTimeout
	case mode.IsLeg():
		runs = t.Leg
	case mode == model.ModeSchemaCreate, mode == model.ModeSchemaDrop:
		runs = schemaJobRunTime
	}
	if runs <= 0 {
		return jobLimits{machine: t.Machine, start: t.Start}
	}
	return jobLimits{machine: t.Machine, start: t.Start, deadline: t.Start + runs}
}

// withSizeAndLimits is j with the size group and the time limits of a Job of mode,
// nodeType being the type of a task's node and taskTimeout its attempt's own
// timeout, which no other mode has. A Job with no size group (sizeGroupOf) and
// a limit a recipe cannot hold are permanent.
func (b *Builder) withSizeAndLimits(j recipe.Job, mode model.Mode, nodeType pkgmodel.NodeType, taskTimeout time.Duration) (recipe.Job, error) {
	l := limitsOf(mode, b.timeouts, taskTimeout)
	var err error
	if j.SizeGroup, err = sizeGroupOf(mode, nodeType); err != nil {
		return recipe.Job{}, fmt.Errorf("job %s: %w", j.Name, err)
	}
	if l.machine != 0 {
		if j.MachineTimeoutSeconds, err = recipeSeconds(l.machine); err != nil {
			return recipe.Job{}, fmt.Errorf("job %s: machine timeout: %w", j.Name, err)
		}
	}
	if j.StartTimeoutSeconds, err = recipeSeconds(l.start); err != nil {
		return recipe.Job{}, fmt.Errorf("job %s: start timeout: %w", j.Name, err)
	}
	if j.DeadlineSeconds, err = recipeSeconds(l.deadline); err != nil {
		return recipe.Job{}, fmt.Errorf("job %s: deadline: %w", j.Name, err)
	}
	return j, nil
}

// recipeSeconds is limit in the whole seconds a recipe holds; a value that is
// not positive or does not fit is permanent.
func recipeSeconds(limit time.Duration) (uint32, error) {
	seconds := int64(limit.Seconds())
	if seconds <= 0 || seconds > math.MaxUint32 {
		return 0, fmt.Errorf("%w: %d seconds is not a recipe's time limit", pkgevents.ErrPermanent, seconds)
	}
	return uint32(seconds), nil
}

// maxLabelValue is the longest value Kubernetes accepts for a label.
const maxLabelValue = 63

// notInLabelValue matches the characters a Kubernetes label value cannot hold.
var notInLabelValue = regexp.MustCompile(`[^a-zA-Z0-9._-]`)

// labelValue coerces an arbitrary string into a value a Job's label can hold:
// each character a label value cannot hold becomes "-", the result is cut to
// 63 characters, and the non-alphanumerics at either end are trimmed, since a
// label value starts and ends with a letter or a digit. A candidate schema
// starts with "_", which Kubernetes would otherwise refuse, and with it the
// whole Job.
func labelValue(s string) string {
	out := notInLabelValue.ReplaceAllString(s, "-")
	if len(out) > maxLabelValue {
		out = out[:maxLabelValue]
	}
	return strings.Trim(out, "-_.")
}
