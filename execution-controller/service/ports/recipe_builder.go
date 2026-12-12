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

// JobDeadlines gives the deadline the recipe of a Job of a mode carries,
// counted from the Job's creation, without writing the recipe: the deadline
// of an attempt whose Run intent is not held (one rebuilt or claimed from its
// worker), which tells when no pod of it can still run. taskTimeout is a
// task's attempt's own timeout, which only that mode reads. Zero is no known
// deadline.
type JobDeadlines interface {
	JobDeadline(mode model.Mode, taskTimeout time.Duration) time.Duration
}
