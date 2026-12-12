package recipes

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The deadline JobDeadline gives each mode is the one the recipe of that
// mode carries, so an attempt whose Run intent is not held is judged by the
// deadline its Job was given. With a 15-minute start timeout and a 30-minute
// leg timeout: a task's Job runs up to the start timeout plus its own
// timeout, a leg's up to the start timeout plus the leg timeout, a schema
// Job's up to the start timeout plus 5 minutes, and a dependents drop's up to
// 30 seconds.
func TestJobDeadline_IsTheDeadlineTheRecipeOfEachModeCarries(t *testing.T) {
	b := goldenBuilder()
	assertDeadline := func(t *testing.T, r recipe.Recipe, mode model.Mode, timeout, want time.Duration) {
		t.Helper()
		assert.Equal(t, want, b.JobDeadline(mode, timeout))
		assert.Equal(t, want, time.Duration(r.Job.DeadlineSeconds)*time.Second, "the recipe's own deadline")
	}

	t.Run("task", func(t *testing.T) {
		spec := goldenDbtRun(t)
		plan, err := b.TaskRecipe(spec)
		require.NoError(t, err)
		assertDeadline(t, plan.Recipe, model.ModeProduction, time.Hour, 75*time.Minute)
	})
	for _, c := range goldenLegs {
		t.Run(c.name, func(t *testing.T) {
			plan, err := b.LegRecipe(c.mode, c.spec(t))
			require.NoError(t, err)
			assertDeadline(t, plan.Recipe, c.mode, 0, 45*time.Minute)
		})
	}
	want := map[model.Mode]time.Duration{
		model.ModeSchemaCreate: 20 * time.Minute, model.ModeSchemaDrop: 20 * time.Minute, model.ModeDependentsDrop: 30 * time.Second,
	}
	for _, c := range goldenWorkerJobs {
		t.Run(c.name, func(t *testing.T) {
			goldenDbtRun(t)
			r, err := b.WorkerJobRecipe(c.mode, c.job)
			require.NoError(t, err)
			assertDeadline(t, r, c.mode, 0, want[c.mode])
		})
	}
}

// A task's attempt whose timeout is not known has no known deadline.
func TestJobDeadline_IsUnknownForATaskWithNoTimeout(t *testing.T) {
	assert.Zero(t, goldenBuilder().JobDeadline(model.ModeProduction, 0))
}
