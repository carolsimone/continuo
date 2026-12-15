package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/require"
)

// The legs whose plans the tests read, by the name legPlanOf takes.
const (
	validationLeg = "validation"
	seedBuildLeg  = "seed_build"
	compileLeg    = "compile"
)

// legPlanOf is the plan of the leg kind for p, with b's commands, as
// LegRecipe builds it.
func legPlanOf(b *Builder, kind string, p legParams) (legPlan, error) {
	switch kind {
	case seedBuildLeg:
		return seedBuildPod(p, b.commands.SeedBuildCommand(p.ProjectName, p.TableName, p.CandidateSchema),
			b.commands.PartialParsePath(p.ProjectName), b.emptySeed)
	case compileLeg:
		return compilePod(p, b.commands.CompileCommand(p.ProjectName), b.commands.ParseCommand(p.ProjectName))
	default:
		return validationPod(p)
	}
}

// legRecipeOf is the recipe of the pod of the leg kind for p, for the tests
// that read a leg's containers.
func legRecipeOf(t *testing.T, b *Builder, kind string, p legParams) recipe.Recipe {
	t.Helper()
	plan, err := legPlanOf(b, kind, p)
	require.NoError(t, err)
	return plan.pod.recipe()
}

// legErr is why the leg kind cannot be planned for p, nil when it can.
func legErr(b *Builder, kind string, p legParams) error {
	_, err := legPlanOf(b, kind, p)
	return err
}

// wantLogin is the roles every container that reaches the warehouse names
// outside a fix's release check: the project's own login.
func wantLogin() []recipe.Role { return []recipe.Role{ownLogin} }
