package recipes

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The main container of a task's Job has the telemetry folder, a scratch
// folder mounted writable that CONTINUO_NODE_TELEMETRY_FOLDER names, where the
// node's runtime writes the file mask's telemetry process reads. No other
// container of a task's Job has it, and no container of another kind of Job.
func TestOnlyATasksMainContainerHasTheTelemetryFolder(t *testing.T) {
	tasks, others := 0, 0
	for kind, r := range recipeKinds(t) {
		task := strings.HasPrefix(kind, "task ")
		assert.Equal(t, task, strings.Contains(strings.Join(r.Scratch, " ")+" ", "telemetry "), "%s: scratch folders %v", kind, r.Scratch)
		for _, c := range r.Containers {
			what := kind + ": container " + c.Name
			mount, mounted := mountAt(c, "/continuo/telemetry")
			if !task || c.Init {
				others++
				assert.False(t, mounted, what)
				assert.False(t, setsEnv(c, recipe.TelemetryFolderEnv), what)
				continue
			}
			tasks++
			assert.Equal(t, recipe.Mount{Scratch: "telemetry", Path: "/continuo/telemetry"}, mount, what)
			assert.Equal(t, "/continuo/telemetry", envOf(c, recipe.TelemetryFolderEnv), what)
		}
	}
	require.NotZero(t, tasks)
	require.NotZero(t, others)
}

// The dbt of a task writes its log into the telemetry folder in the form mask's
// telemetry process reads: JSON at debug level, a new file every 10 MiB, as
// dbt's own default is. Each setting carries both names dbt knows it by, so an
// image that sets either one cannot put its own value in its place. What dbt
// prints stays the team's to choose: no container sets its level or its format.
func TestATasksDbtWritesTheLogNodeTelemetryReads(t *testing.T) {
	checked := 0
	for kind, r := range recipeKinds(t) {
		env := envMap(r.Main().Env)
		for _, name := range []string{"LOG_LEVEL", "LOG_FORMAT"} {
			assert.NotContains(t, env, "DBT_"+name, kind)
			assert.NotContains(t, env, "DBT_ENGINE_"+name, kind)
		}
		if !strings.HasPrefix(kind, "task dbt") {
			assert.NotContains(t, env, "DBT_LOG_FORMAT_FILE", kind)
			continue
		}
		checked++
		for name, want := range map[string]string{
			"LOG_PATH": "/continuo/telemetry", "LOG_FORMAT_FILE": "json", "LOG_LEVEL_FILE": "debug", "LOG_FILE_MAX_BYTES": "10485760",
		} {
			assert.Equal(t, want, env["DBT_"+name], "%s: DBT_%s", kind, name)
			assert.Equal(t, want, env["DBT_ENGINE_"+name], "%s: DBT_ENGINE_%s", kind, name)
		}
	}
	require.NotZero(t, checked)
}
