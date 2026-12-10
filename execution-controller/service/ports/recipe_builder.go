package ports

import (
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
