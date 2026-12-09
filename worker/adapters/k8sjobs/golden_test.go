package k8sjobs_test

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

// goldenDir holds the golden files execution-controller's tests write: for
// each kind of dbt task and each Python kind, <case>.recipe.json, its recipe,
// and <case>.execution-controller-job.json, execution-controller's Job of the
// same attempt.
const goldenDir = "../../../pkg/recipe/testdata/"

// goldenCases are the kinds of dbt task and the Python kinds the golden files
// describe.
var goldenCases = []string{
	"dbt-run", "dbt-test", "dbt-build", "dbt-full-refresh",
	"seed-dependents-check", "seed-full-refresh-override", "seed-load-report",
	"python-node", "python-csv", "python-api",
}

func goldenSettings() k8sjobs.Settings {
	return k8sjobs.Settings{Namespace: "continuo-jobs", WorkerID: "worker", JobServiceAccount: "continuo-job"}
}

func readGoldenRecipe(t *testing.T, name string) recipe.Recipe {
	t.Helper()
	raw, err := os.ReadFile(goldenDir + name + ".recipe.json") //nolint:gosec // G304: one of the golden files execution-controller's tests write.
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	return r
}

// plannedChanges applies to execution-controller's Job of a task the changes
// the worker's Job makes on purpose:
//   - no hydrate-parse-cache init container, nor its /tmp: the parse cache is
//     not staged, so the pod holds no storage keys and dbt parses in full;
//   - every image pulled only when the node lacks it: a recipe holds no pull
//     policy, and an image named by digest is the same image whatever the
//     policy;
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
	spec := &job.Spec.Template.Spec
	spec.InitContainers = slices.DeleteFunc(spec.InitContainers, func(c corev1.Container) bool { return c.Name == "hydrate-parse-cache" })
	if len(spec.InitContainers) == 0 {
		spec.InitContainers = nil
	}
	spec.Volumes = slices.DeleteFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == "tmp-hydrate-parse-cache" })
	for _, list := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range list {
			list[i].ImagePullPolicy = corev1.PullIfNotPresent
		}
	}
	grace := int64(workerprotocol.PodStopGrace.Seconds())
	spec.TerminationGracePeriodSeconds = &grace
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

// The Job the worker builds from each golden recipe equals
// execution-controller's Job of the same task, apart from the planned changes:
// a python-csv node's storage keys reach its container by Secret and key.
func TestTheJobOfEachGoldenRecipeIsExecutionControllersJob(t *testing.T) {
	for _, name := range goldenCases {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(goldenDir + name + ".execution-controller-job.json") //nolint:gosec // G304: one of the golden files execution-controller's tests write.
			require.NoError(t, err)
			var ecJob batchv1.Job
			require.NoError(t, json.Unmarshal(raw, &ecJob))
			plannedChanges(&ecJob)

			got := k8sjobs.JobOf(goldenSettings(), readGoldenRecipe(t, name), "3f9c2a7e-attempt", 1041)

			want, err := json.MarshalIndent(ecJob, "", "  ")
			require.NoError(t, err)
			gotJSON, err := json.MarshalIndent(got, "", "  ")
			require.NoError(t, err)
			assert.Equal(t, string(want), string(gotJSON))
		})
	}
}
