package recipes

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dbt sends anonymous usage events to its collector at each command unless it
// is told not to. A Job pod that the Job network policy limits cannot reach
// the collector, and dbt waits for it, about 10 seconds a command, so every
// dbt container of every recipe (the one that names dbt's target path,
// DBT_TARGET_PATH) runs with dbt's usage tracking off. The golden recipes are
// the builder's output for every kind of Job (their golden tests hold them to
// it).
func TestEveryDbtContainerRunsWithDbtsUsageTrackingOff(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(goldenDir, "*.recipe.json"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	dbtContainers := 0
	for _, f := range files {
		raw, err := os.ReadFile(f) //nolint:gosec // G304: one of this package's golden files, listed by the glob above.
		require.NoError(t, err)
		r, err := recipe.Decode(raw)
		require.NoError(t, err, f)
		for _, c := range r.Containers {
			env := map[string]string{}
			for _, e := range c.Env {
				env[e.Name] = e.Value
			}
			if _, dbt := env["DBT_TARGET_PATH"]; !dbt {
				continue
			}
			dbtContainers++
			assert.Equal(t, "1", env["DO_NOT_TRACK"], "%s: %s", filepath.Base(f), c.Name)
			assert.Equal(t, "false", env["DBT_SEND_ANONYMOUS_USAGE_STATS"], "%s: %s", filepath.Base(f), c.Name)
		}
	}
	assert.GreaterOrEqual(t, dbtContainers, 19, "the dbt containers of the task, seed build and compile recipes")
}
