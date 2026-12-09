package ports

import (
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// RecipeBuilder writes the recipe of the Job of one attempt of a task, a dbt
// task's whatever its operation or a Python node's run or build, which the
// worker follows, with where execution-controller keeps each file the recipe
// names. A dispatch whose Job cannot run is refused with the error the
// Deployer would return, permanent ones wrapping events.ErrPermanent.
type RecipeBuilder interface {
	TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error)
}
