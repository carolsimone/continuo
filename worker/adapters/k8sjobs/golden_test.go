package k8sjobs_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
	"seed-dependents-check", "seed-full-refresh-override", "seed-load-trino",
	"python-node", "python-csv", "python-api",
}

// goldenImage and goldenFileURL are the worker's image and the address of its
// file port, which its stage steps run from and reach.
const (
	goldenImage   = "ghcr.io/carolsimone/worker@sha256:77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1"
	goldenFileURL = "http://worker-files.continuo:8098"
)

// goldenContinuoDbt and goldenRuntime are continuo's own images the golden
// recipes name: continuo-dbt's, whose install step is the worker's own copy
// of the program, and the runtime's, which reads a file continuo's side wrote
// only as data.
const (
	goldenContinuoDbt = "ghcr.io/carolsimone/continuo-dbt@sha256:2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41"
	goldenRuntime     = "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07"
)

// goldenNow is when the golden Jobs are created.
var goldenNow = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

func goldenSettings(t testing.TB) k8sjobs.Settings {
	t.Helper()
	key, err := filelink.NewKey()
	require.NoError(t, err)
	links, err := filelink.NewSigner(key)
	require.NoError(t, err)
	return k8sjobs.Settings{Namespace: "continuo-jobs", WorkerID: "worker", JobServiceAccount: "continuo-job",
		Steps: k8sjobs.Steps{Image: goldenImage, URL: goldenFileURL, Links: links}, ScratchSizeLimitBytes: 10 << 30,
		Rules: rules.Rules{ContinuoDbt: goldenContinuoDbt, ContinuoImages: []string{goldenRuntime},
			AllowedImages: []string{"ghcr.io/carolsimone", "acme", "registry.acme.com"}, MaxDeadlineSeconds: 612000}}
}

func readGoldenRecipe(t testing.TB, name string) recipe.Recipe {
	t.Helper()
	raw, err := os.ReadFile(goldenDir + name + ".recipe.json") //nolint:gosec // G304: one of the golden files execution-controller's tests write.
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	return r
}

// plannedChanges applies to execution-controller's Job of a task the changes
// the worker's Job makes on purpose:
//   - in place of the hydrate-parse-cache init container and its /tmp, the
//     worker's stage-in step, first, run from the worker's image as
//     continuo's own images run, which reads the parse cache through the
//     worker's file port with a link that works until the Job's deadline, so
//     the pod holds no storage keys (continuo-dbt copies the project, the
//     staged parse cache with it, only when the dbt container runs, after
//     every init container), and which names the stamp the parse cache must
//     match, since the dbt container reads it with the warehouse Secret;
//   - every image pulled only when the node lacks it: a recipe holds no pull
//     policy, and an image named by digest is the same image whatever the
//     policy;
//   - the worker's label on the Job and its pod, which keeps the Job out of
//     execution-controller's own watch;
//   - the worker's notes on the Job: the attempt, the Run intent, the
//     recipe's time limits and its inputs;
//   - the pod's termination grace period set to workerprotocol.PodStopGrace,
//     the value execution-controller counts on when it settles an attempt of
//     an offline worker (Kubernetes' default, written out);
//   - Kubernetes' own time-to-live a week past the worker's debugging window
//     (none in these settings), a last resort: the worker deletes the Job
//     once its exit record is stored and the debugging window passed;
//   - every scratch folder limited to the worker's size (10Gi in these
//     settings).
func plannedChanges(t *testing.T, s k8sjobs.Settings, job *batchv1.Job) {
	t.Helper()
	spec := &job.Spec.Template.Spec
	staged := false
	for i, c := range spec.InitContainers {
		if c.Name != "hydrate-parse-cache" {
			continue
		}
		staged = true
		token := s.Steps.Links.Token(filelink.Link{Job: job.Name, Attempt: "3f9c2a7e-attempt", File: "parse-cache",
			CacheKey: "parse-cache/sales/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1",
			Expires:  goldenNow.Add(4500 * time.Second), Stamped: true,
			StampName: recipe.StampName{Path: "sales/parse-cache/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1/partial_parse.msgpack"}})
		files := `[{"file":"parse-cache","url":"` + goldenFileURL + `/files/` + token +
			`","path":"/stage/parse-cache/partial_parse.msgpack","optional":true}]`
		stageIn := c.DeepCopy()
		stageIn.Name, stageIn.Image, stageIn.Command = "stage-in", goldenImage, []string{"worker", "stage-in"}
		stageIn.Env = []corev1.EnvVar{{Name: "CONTINUO_STAGE_FILES", Value: files}}
		stageIn.VolumeMounts = []corev1.VolumeMount{{Name: "parse-cache", MountPath: "/stage/parse-cache"}}
		spec.InitContainers = append([]corev1.Container{*stageIn}, slices.Delete(spec.InitContainers, i, i+1)...)
		break
	}
	spec.Volumes = slices.DeleteFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == "tmp-hydrate-parse-cache" })
	for _, v := range spec.Volumes {
		v.EmptyDir.SizeLimit = resource.NewQuantity(s.ScratchSizeLimitBytes, resource.BinarySI)
	}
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
	if staged {
		job.Annotations["continuo-worker/inputs"] = `[{"id":"parse-cache","optional":true}]`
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
			settings := goldenSettings(t)
			plannedChanges(t, settings, &ecJob)

			got := k8sjobs.JobOf(settings, readGoldenRecipe(t, name), "3f9c2a7e-attempt", 1041, goldenNow)

			want, err := json.MarshalIndent(ecJob, "", "  ")
			require.NoError(t, err)
			gotJSON, err := json.MarshalIndent(got, "", "  ")
			require.NoError(t, err)
			assert.Equal(t, string(want), string(gotJSON))
		})
	}
}

// Whatever a recipe asks for, the Job the worker builds from it keeps the
// worker's fixed rules: a Job in the worker's namespace that Kubernetes never
// retries, a pod with no host network, process or IPC namespace, no host port
// and no Kubernetes token, whose only volumes are empty scratch folders with
// the worker's size limit, and whose every container runs under Kubernetes'
// Restricted settings (no privilege, no escalation, every capability dropped,
// the RuntimeDefault seccomp profile, a user other than root) in the working
// folder its image names.
func TestEveryGoldenRecipesJobKeepsTheWorkersFixedRules(t *testing.T) {
	paths, err := filepath.Glob(goldenDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	settings := goldenSettings(t)
	for _, p := range paths {
		name := strings.TrimSuffix(filepath.Base(p), ".recipe.json")
		job := k8sjobs.JobOf(settings, readGoldenRecipe(t, name), "attempt-1", 1, goldenNow)
		spec := job.Spec.Template.Spec
		assert.Equal(t, "continuo-jobs", job.Namespace, name)
		require.NotNil(t, job.Spec.BackoffLimit, name)
		assert.Zero(t, *job.Spec.BackoffLimit, name)
		assert.False(t, spec.HostNetwork || spec.HostPID || spec.HostIPC, name)
		require.NotNil(t, spec.AutomountServiceAccountToken, name)
		assert.False(t, *spec.AutomountServiceAccountToken, name)
		for _, v := range spec.Volumes {
			require.NotNil(t, v.EmptyDir, "%s: volume %s", name, v.Name)
			require.NotNil(t, v.EmptyDir.SizeLimit, "%s: volume %s", name, v.Name)
			assert.Equal(t, int64(10<<30), v.EmptyDir.SizeLimit.Value(), "%s: volume %s", name, v.Name)
		}
		require.NotNil(t, spec.SecurityContext, name)
		require.NotNil(t, spec.SecurityContext.SeccompProfile, name)
		assert.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, spec.SecurityContext.SeccompProfile.Type, name)
		require.NotNil(t, spec.SecurityContext.RunAsNonRoot, name)
		assert.True(t, *spec.SecurityContext.RunAsNonRoot, name)
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			assert.Empty(t, c.WorkingDir, "%s: container %s", name, c.Name)
			for _, port := range c.Ports {
				assert.Zero(t, port.HostPort, "%s: container %s", name, c.Name)
			}
			sc := c.SecurityContext
			require.NotNil(t, sc, "%s: container %s", name, c.Name)
			assert.False(t, sc.Privileged != nil && *sc.Privileged, "%s: container %s", name, c.Name)
			require.NotNil(t, sc.AllowPrivilegeEscalation, "%s: container %s", name, c.Name)
			assert.False(t, *sc.AllowPrivilegeEscalation, "%s: container %s", name, c.Name)
			require.NotNil(t, sc.Capabilities, "%s: container %s", name, c.Name)
			assert.Equal(t, []corev1.Capability{"ALL"}, sc.Capabilities.Drop, "%s: container %s", name, c.Name)
		}
	}
}
