package ports

import (
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// RecipeBuilder writes the recipe of the Job of one dbt run, which the worker
// follows. A dispatch whose Job cannot run is refused with the error the
// Deployer would return, permanent ones wrapping events.ErrPermanent.
type RecipeBuilder interface {
	RunRecipe(spec deploy.JobSpec) (recipe.Recipe, error)
}
