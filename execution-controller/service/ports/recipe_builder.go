package ports

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// RecipeBuilder writes the recipe of a Job the worker follows, with where
// execution-controller keeps each file the recipe names: TaskRecipe the Job
// of one attempt of a task, a dbt task's whatever its operation or a Python
// node's run or build, and LegRecipe the Job of one release check leg
// (model.ModeValidation, model.ModeSeedBuild or model.ModeCompile). A request
// whose Job cannot run is refused with an error, permanent ones wrapping
// events.ErrPermanent.
type RecipeBuilder interface {
	TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error)
	LegRecipe(mode model.Mode, spec deploy.ValidationJobSpec) (workerconn.RunPlan, error)
}

// JobDeadlineBounds gives the longest deadline the recipe of a Job of a mode
// can have given it under any setting execution-controller accepts, counted
// from the Job's creation and its wait for a machine included: the deadline of an attempt whose Run intent is not
// held (one rebuilt for a lost record or claimed from an earlier
// execution-controller), whose Job was given a deadline no record keeps, so
// that no setting changed since can make it look shorter. taskTimeout is a
// task's attempt's own timeout, as its dispatch carried it, which only that
// mode reads. Zero is no known bound.
type JobDeadlineBounds interface {
	JobDeadlineBound(mode model.Mode, taskTimeout time.Duration) time.Duration
}
