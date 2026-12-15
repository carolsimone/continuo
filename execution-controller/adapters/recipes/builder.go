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
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

// Builder writes the recipes of the Jobs the worker runs. It holds the dbt
// command dialect of every project and the Jobs' time limits, so those stay
// out of the domain and application layers.
type Builder struct {
	commands ports.CommandResolver
	// startTimeout is how long a Job's pod may take to start any container,
	// which every deadline includes, since the worker counts a Job's deadline
	// from its creation; legTimeout is how long a release check leg's
	// container may run.
	startTimeout time.Duration
	legTimeout   time.Duration
	// emptySeed is the install's warehouse engine, whose empty seed load
	// continuo-dbt runs in a release check's seed build (--empty-seed).
	emptySeed string
}

var (
	_ ports.RecipeBuilder     = (*Builder)(nil)
	_ ports.WorkerJobRecipes  = (*Builder)(nil)
	_ ports.JobDeadlineBounds = (*Builder)(nil)
)

// New returns a Builder whose recipes run each project's dbt commands as
// commands resolves them. A task's Job runs up to startTimeout plus the task's
// own timeout, a release check leg's up to startTimeout plus legTimeout. A
// release check's seed build loads its seed with no rows the way of engine,
// the install's warehouse engine.
func New(commands ports.CommandResolver, startTimeout, legTimeout time.Duration, engine string) *Builder {
	return &Builder{commands: commands, startTimeout: startTimeout, legTimeout: legTimeout, emptySeed: engine}
}

// jobDeadline is the deadline the recipe of a Job of mode carries, counted
// from the Job's creation, so the start timeout is in it: a task's attempt's
// the start timeout plus taskTimeout, a release check leg's the start timeout
// plus the leg timeout, a schema Job's the start timeout plus
// schemaJobRunTime, and a dependents drop's dropDeadline. It is zero for any
// other mode.
func (b *Builder) jobDeadline(mode model.Mode, taskTimeout time.Duration) time.Duration {
	return deadlineOf(mode, b.startTimeout, b.legTimeout, taskTimeout)
}

// JobDeadlineBound is the longest deadline the recipe of a Job of mode can
// have carried under any setting execution-controller accepts: jobDeadline
// with the longest start timeout (pkgconfig.MaxJobStartTimeout) and the
// longest leg timeout (pkgconfig.MaxTaskTimeout), and taskTimeout, a task's
// attempt's own timeout as its dispatch carried it. It is zero, no known
// bound, for a task's attempt with no timeout and for any other mode.
func (b *Builder) JobDeadlineBound(mode model.Mode, taskTimeout time.Duration) time.Duration {
	return deadlineOf(mode, pkgconfig.MaxJobStartTimeout, pkgconfig.MaxTaskTimeout, taskTimeout)
}

// deadlineOf is the deadline of a Job of mode whose pod may take startTimeout
// to start, a leg's container legTimeout and a task's container taskTimeout to
// run.
func deadlineOf(mode model.Mode, startTimeout, legTimeout, taskTimeout time.Duration) time.Duration {
	switch {
	case mode == model.ModeProduction:
		if taskTimeout <= 0 {
			return 0
		}
		return startTimeout + taskTimeout
	case mode.IsLeg():
		return startTimeout + legTimeout
	case mode == model.ModeSchemaCreate, mode == model.ModeSchemaDrop:
		return startTimeout + schemaJobRunTime
	case mode == model.ModeDependentsDrop:
		return dropDeadline
	}
	return 0
}

// recipeSeconds is seconds as a recipe holds it; a value that is not
// positive or does not fit is permanent.
func recipeSeconds(seconds int64) (uint32, error) {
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
