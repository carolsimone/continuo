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

// The recipe of every kind of Job names the machine timeout, the start timeout
// and the deadline of its pod, the start timeout plus how long its container may
// run: a task's own timeout (an hour here), a leg's timeout, or 5 minutes for a
// schema Job. A dependents drop names no machine timeout: its 20 seconds to
// start and its 30 seconds in all include the wait for a machine.
func TestEveryRecipeNamesTheTimeLimitsOfItsJob(t *testing.T) {
	b := New(commandcfg.Defaults(), Timeouts{Machine: 40 * time.Minute, Start: 10 * time.Minute, Leg: 3 * time.Hour}, "postgres")
	type limits struct{ machine, start, deadline time.Duration }
	leg := limits{40 * time.Minute, 10 * time.Minute, 190 * time.Minute}
	schema := limits{40 * time.Minute, 10 * time.Minute, 15 * time.Minute}
	want := map[model.Mode]limits{
		model.ModeProduction: {40 * time.Minute, 10 * time.Minute, 70 * time.Minute}, model.ModeValidation: leg, model.ModeSeedBuild: leg,
		model.ModeCompile: leg, model.ModeTableCheck: leg, model.ModeSchemaCreate: schema, model.ModeSchemaDrop: schema,
		model.ModeDependentsDrop: {0, 20 * time.Second, 30 * time.Second},
	}
	seen := map[model.Mode]bool{}
	for name, c := range recipesOfEveryMode(t, b) {
		j := c.r.Job
		assert.Equal(t, want[c.mode], limits{time.Duration(j.MachineTimeoutSeconds) * time.Second,
			time.Duration(j.StartTimeoutSeconds) * time.Second, time.Duration(j.DeadlineSeconds) * time.Second}, name)
		seen[c.mode] = true
	}
	assert.Len(t, seen, len(want), "a recipe of every mode was written")
}

// JobDeadlineBound is the longest a Job of each mode can exist under any
// setting execution-controller accepts: the recipe a Builder with the longest
// machine timeout (24 hours), start timeout (2 hours) and leg timeout (168
// hours) writes gives its Job exactly it, and the recipe of a Builder with
// shorter ones less. A task's attempt's bound is the longest machine and start
// timeouts plus its own timeout, a leg's those plus the longest leg timeout, a
// schema Job's those plus 5 minutes, and a dependents drop's 30 seconds, which
// no setting moves.
func TestJobDeadlineBound_IsTheLifetimeOfTheJobWrittenUnderTheLongestSettings(t *testing.T) {
	longest := New(commandcfg.Defaults(), Timeouts{Machine: pkgconfig.MaxJobMachineTimeout, Start: pkgconfig.MaxJobStartTimeout,
		Leg: pkgconfig.MaxTaskTimeout}, "postgres")
	want := map[model.Mode]time.Duration{
		model.ModeProduction: 27 * time.Hour, model.ModeValidation: 194 * time.Hour, model.ModeSeedBuild: 194 * time.Hour,
		model.ModeCompile: 194 * time.Hour, model.ModeTableCheck: 194 * time.Hour, model.ModeSchemaCreate: 26*time.Hour + 5*time.Minute,
		model.ModeSchemaDrop: 26*time.Hour + 5*time.Minute, model.ModeDependentsDrop: 30 * time.Second,
	}
	shorter := goldenBuilder()
	shortRecipes := recipesOfEveryMode(t, shorter)
	for name, c := range recipesOfEveryMode(t, longest) {
		bound := shorter.JobDeadlineBound(c.mode, time.Hour)
		assert.Equal(t, want[c.mode], bound, name)
		assert.Equal(t, bound, c.r.Job.Lifetime(), "%s: the recipe under the longest settings", name)
		assert.LessOrEqual(t, shortRecipes[name].r.Job.Lifetime(), bound, "%s: the recipe under shorter settings", name)
	}
}

// A task's attempt whose timeout is not known has no known bound.
func TestJobDeadlineBound_IsUnknownForATaskWithNoTimeout(t *testing.T) {
	assert.Zero(t, goldenBuilder().JobDeadlineBound(model.ModeProduction, 0))
}
