package k8sjobs_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
)

// The golden files execution-controller's tests write: the recipe of a dbt
// run, and execution-controller's Job of the same run.
const (
	goldenRecipe                 = "../../../pkg/recipe/testdata/dbt-run.recipe.json"
	goldenExecutionControllerJob = "../../../pkg/recipe/testdata/dbt-run.execution-controller-job.json"
)

func goldenSettings() k8sjobs.Settings {
	return k8sjobs.Settings{Namespace: "continuo-jobs", WorkerID: "worker", JobServiceAccount: "continuo-job"}
}

func readGoldenRecipe(t *testing.T) recipe.Recipe {
	t.Helper()
	raw, err := os.ReadFile(goldenRecipe)
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	return r
}

// plannedChanges applies to execution-controller's Job of a dbt run the changes the worker's
// Job makes on purpose:
//   - no hydrate-parse-cache init container, nor its /tmp: the parse cache is
//     not staged, so the pod holds no storage keys and dbt parses in full;
//   - the worker's label on the Job and its pod, which keeps the Job out of
//     execution-controller's own watch;
//   - the worker's notes on the Job: the attempt, the Run intent and the
//     recipe's time limits;
//   - the pod's termination grace period set to workerprotocol.PodStopGrace,
//     the value execution-controller counts on when it settles an attempt of
//     an offline worker (Kubernetes' default, written out);
//   - Kubernetes' own time-to-live a week past the worker's debugging window
//     (none in these settings), a last resort: the worker deletes the Job
//     once its exit record is stored and the debugging window passed.
func plannedChanges(job *batchv1.Job) {
	job.Spec.Template.Spec.InitContainers = nil
	volumes := job.Spec.Template.Spec.Volumes[:0]
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name != "tmp-hydrate-parse-cache" {
			volumes = append(volumes, v)
		}
	}
	job.Spec.Template.Spec.Volumes = volumes
	grace := int64(workerprotocol.PodStopGrace.Seconds())
	job.Spec.Template.Spec.TerminationGracePeriodSeconds = &grace
	job.Labels[recipe.WorkerLabel] = "worker"
	job.Spec.Template.Labels[recipe.WorkerLabel] = "worker"
	job.Annotations = map[string]string{
		"continuo-worker/attempt":               "3f9c2a7e-attempt",
		"continuo-worker/intent":                "1041",
		"continuo-worker/start-timeout-seconds": "900",
		"continuo-worker/deadline-seconds":      "4500",
		"continuo-worker/stop-on-start-error":   "true",
	}
	week := int32(7 * 24 * 60 * 60)
	job.Spec.TTLSecondsAfterFinished = &week
}

// The Job the worker builds from the golden recipe equals execution-controller's Job of the
// same dbt run, apart from the planned changes.
func TestTheJobOfTheGoldenRecipeIsExecutionControllersJob(t *testing.T) {
	raw, err := os.ReadFile(goldenExecutionControllerJob)
	require.NoError(t, err)
	var ecJob batchv1.Job
	require.NoError(t, json.Unmarshal(raw, &ecJob))
	plannedChanges(&ecJob)

	got := k8sjobs.JobOf(goldenSettings(), readGoldenRecipe(t), "3f9c2a7e-attempt", 1041)

	want, err := json.MarshalIndent(ecJob, "", "  ")
	require.NoError(t, err)
	gotJSON, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(gotJSON))
}
