package ports

import (
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// WorkerJobRecipes writes the recipe of one try of one of continuo's own
// Jobs the worker runs: a schema Job (model.ModeSchemaCreate,
// model.ModeSchemaDrop) or a dependents drop (model.ModeDependentsDrop). Such a recipe
// names no file. A try whose Job cannot run (an install with no validation
// image or no warehouse Secret) is refused with an error.
type WorkerJobRecipes interface {
	WorkerJobRecipe(mode model.Mode, job command.WorkerJob) (recipe.Recipe, error)
}
