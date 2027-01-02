package e2e

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/require"
)

// releaseCheckTimeModels is how many models the timed project has.
const releaseCheckTimeModels = 50

// TestReleaseCheckTime prints how long a release check takes for a release that
// changes 1 model of a dbt project of 50, and for one that changes all 50: from
// the release's request until it is live. It is a measurement, not a test of
// the suite: it runs only when E2E_RELEASE_CHECK_TIME is set, on a stack
// scripts/setup.sh started, on the stack's warehouse engine:
//
//	docker exec -e E2E_RELEASE_CHECK_TIME=1 e2e-runner go test -v -count=1 -timeout 100m -run '^TestReleaseCheckTime$' /app/tests/e2e/...
//
// The models read nothing, so all the Jobs of a release may run at once, up to
// execution-controller's MAX_CONCURRENT_JOBS. The first release, which finds no
// table in production, is not timed.
func TestReleaseCheckTime(t *testing.T) {
	if os.Getenv("E2E_RELEASE_CHECK_TIME") == "" {
		t.Skip("a measurement: set E2E_RELEASE_CHECK_TIME to run it")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Minute)
	defer cancel()
	s := newSchemaCheckStack(t, ctx, setupClients(t, ctx), schemaCheckProjects)
	defer s.restore(t)

	model := func(files fstest.MapFS, n, version int) {
		files[fmt.Sprintf("dbt/models/tables/sc_time_%02d.sql", n)] = &fstest.MapFile{
			Data: []byte(fmt.Sprintf("select cast(%d as integer) as id, cast('v%d' as varchar(10)) as version", n, version))}
	}
	project := fstest.MapFS{}
	for name, file := range s.live {
		if strings.HasPrefix(name, "dbt/") && !strings.HasPrefix(name, "dbt/models/") && !strings.HasPrefix(name, "dbt/snapshots/") {
			project[name] = file
		}
	}
	for n := range releaseCheckTimeModels {
		model(project, n, 0)
	}
	first := s.release(t, ctx, "time-first", "dbt", project)
	require.Equal(t, "promoted", first.status, first.message)
	s.runSchedules(t, ctx)

	version := 0
	for _, size := range []struct{ changed, times int }{{1, 10}, {releaseCheckTimeModels, 5}} {
		var took []time.Duration
		for range size.times {
			version++
			files := fstest.MapFS{}
			for name, file := range s.live {
				files[name] = file
			}
			for n := range size.changed {
				model(files, n, version)
			}
			ended := s.release(t, ctx, fmt.Sprintf("time-%d", size.changed), "dbt", files)
			require.Equal(t, "promoted", ended.status, ended.message)
			took = append(took, s.releaseCheckTime(t))
		}
		slices.Sort(took)
		t.Logf("RELEASE CHECK TIME engine=%s changed_models=%d times=%d median=%s all=%v",
			s.engine, size.changed, size.times, took[len(took)/2], took)
	}
}

// releaseCheckTime is how long the last release took from the first step
// release-controller recorded of it until it was live, and logs each step.
func (s *schemaCheckStack) releaseCheckTime(t *testing.T) time.Duration {
	t.Helper()
	steps, _ := getReleaseJSON(t, s.clients, s.releaseID)["transitions"].([]any)
	require.NotEmpty(t, steps, "the steps of the release %s", s.releaseID)
	var first, last time.Time
	line := ""
	for i, raw := range steps {
		step, _ := raw.(map[string]any)
		text, _ := step["at"].(string)
		at, err := time.Parse(time.RFC3339Nano, text)
		require.NoError(t, err, "the time of the step %v", step)
		if i == 0 {
			first, last = at, at
		}
		line += fmt.Sprintf(" %v after %s", step["to"], at.Sub(last).Round(time.Millisecond))
		last = at
	}
	t.Logf("release %s:%s", s.releaseID, line)
	return last.Sub(first).Round(time.Millisecond)
}
