package recipes

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// modeRecipe is the recipe of a Job and the mode of its deployment.
type modeRecipe struct {
	mode model.Mode
	r    recipe.Recipe
}

// recipesOfEveryMode writes, with b, the recipe of a Job of every mode: a
// task's attempt with a one-hour timeout, each leg and each of continuo's own
// Jobs.
func recipesOfEveryMode(t *testing.T, b *Builder) map[string]modeRecipe {
	t.Helper()
	out := map[string]modeRecipe{}
	spec := goldenDbtRun(t)
	plan, err := b.TaskRecipe(spec)
	require.NoError(t, err)
	out["task"] = modeRecipe{model.ModeProduction, plan.Recipe}
	for _, c := range goldenLegs {
		plan, err := b.LegRecipe(c.mode, c.spec(t))
		require.NoError(t, err, c.name)
		out[c.name] = modeRecipe{c.mode, plan.Recipe}
	}
	for _, c := range goldenWorkerJobs {
		r, err := b.WorkerJobRecipe(c.mode, c.job)
		require.NoError(t, err, c.name)
		out[c.name] = modeRecipe{c.mode, r}
	}
	return out
}

// JobDeadlineBound is the longest deadline the recipe of a Job of each mode
// can carry under any setting execution-controller accepts: the recipe a
// Builder with the longest start timeout (2 hours) and the longest leg
// timeout (168 hours) writes carries exactly it, and the recipe of a Builder
// with shorter ones carries less. A task's attempt's bound is the longest
// start timeout plus its own timeout, a leg's that plus the longest leg
// timeout, a schema Job's that plus 5 minutes, and a dependents drop's 30
// seconds, which no setting moves.
func TestJobDeadlineBound_IsTheDeadlineOfTheRecipeWrittenUnderTheLongestSettings(t *testing.T) {
	longest := New(commandcfg.Defaults(), pkgconfig.MaxJobStartTimeout, pkgconfig.MaxTaskTimeout, "postgres")
	want := map[model.Mode]time.Duration{
		model.ModeProduction: 3 * time.Hour, model.ModeValidation: 170 * time.Hour, model.ModeSeedBuild: 170 * time.Hour,
		model.ModeCompile: 170 * time.Hour, model.ModeTableCheck: 170 * time.Hour, model.ModeSchemaCreate: 2*time.Hour + 5*time.Minute,
		model.ModeSchemaDrop: 2*time.Hour + 5*time.Minute, model.ModeDependentsDrop: 30 * time.Second,
	}
	shorter := goldenBuilder()
	shortRecipes := recipesOfEveryMode(t, shorter)
	for name, c := range recipesOfEveryMode(t, longest) {
		bound := shorter.JobDeadlineBound(c.mode, time.Hour)
		assert.Equal(t, want[c.mode], bound, name)
		assert.Equal(t, bound, time.Duration(c.r.Job.DeadlineSeconds)*time.Second, "%s: the recipe under the longest settings", name)
		assert.LessOrEqual(t, time.Duration(shortRecipes[name].r.Job.DeadlineSeconds)*time.Second, bound, "%s: the recipe under shorter settings", name)
	}
}

// A task's attempt whose timeout is not known has no known bound.
func TestJobDeadlineBound_IsUnknownForATaskWithNoTimeout(t *testing.T) {
	assert.Zero(t, goldenBuilder().JobDeadlineBound(model.ModeProduction, 0))
}
