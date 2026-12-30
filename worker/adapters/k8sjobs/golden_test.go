package k8sjobs_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/adapters/stage"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden Jobs under testdata")

// goldenRecipeDir holds the golden recipes execution-controller's tests
// write, <case>.recipe.json, one for each kind of Job the worker runs;
// goldenJobDir holds the Job the worker builds from each, <case>.job.json.
const (
	goldenRecipeDir = "../../../pkg/recipe/testdata/"
	goldenJobDir    = "testdata/"
)

// goldenImage and goldenFileURL are the worker's image and the address of its
// file port, which its stage steps run from and reach, and goldenTelemetryURL
// the address of its telemetry port, which mask's telemetry process sends to.
const (
	goldenImage        = "ghcr.io/carolsimone/worker@sha256:77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1"
	goldenFileURL      = "http://worker-files.continuo:8098"
	goldenTelemetryURL = "http://worker.continuo:8101"
)

// goldenContinuoDbt and goldenRuntime are continuo's own images the golden
// recipes name: continuo-dbt's, whose install step is the worker's own copy
// of the program, and the runtime's, which reads a file continuo's side wrote
// only as data.
const (
	goldenContinuoDbt = "ghcr.io/carolsimone/continuo-dbt@sha256:2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41"
	goldenRuntime     = "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07"
)

// goldenImages are continuo's images the check Jobs run, as the golden
// settings name them: by digest, under continuo's own repository.
var goldenImages = checks.Images{Worker: goldenImage, ContinuoDbt: goldenContinuoDbt, Validation: goldenRuntime}

// goldenNow is when the golden Jobs are created, goldenAttempt the attempt
// and goldenIntent the Run intent each one is created for.
var goldenNow = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

const (
	goldenAttempt = "3f9c2a7e-attempt"
	goldenIntent  = 1041
)

// goldenLinkKey is the key the golden Jobs' file links are signed with:
// fixed, so each link's token, and with it each golden Job, is the same on
// every run.
var goldenLinkKey = bytes.Repeat([]byte{0x2a}, filelink.KeyBytes)

func goldenSettings(t testing.TB) k8sjobs.Settings {
	t.Helper()
	links, err := filelink.NewSigner(goldenLinkKey)
	require.NoError(t, err)
	return k8sjobs.Settings{Namespace: "continuo-jobs", WorkerID: "worker", JobServiceAccount: "continuo-job",
		Steps: k8sjobs.Steps{Image: goldenImage, URL: goldenFileURL, Links: links}, TelemetryURL: goldenTelemetryURL,
		ScratchSizeLimitBytes: 10 << 30, Sizes: goldenSizes(),
		Rules: rules.Rules{ContinuoDbt: goldenContinuoDbt, ContinuoImages: []string{goldenRuntime},
			AllowedImages: []string{"ghcr.io/carolsimone", "acme", "registry.acme.com"}, MaxDeadlineSeconds: 698400,
			SecretRoles: goldenSecretRoles}}
}

// goldenSizes are the worker's default Job sizes, with a compile of the project
// sales that may use 4 GiB.
func goldenSizes() jobsize.Settings {
	sizes, limit := jobsize.Defaults(), int64(4)<<30
	sizes.Projects = map[string]map[model.SizeGroup]jobsize.Size{"sales": {model.SizeGroupCompile: {MemoryLimit: &limit}}}
	return sizes
}

// goldenSecretRoles map the roles of the golden recipes' projects, sales (dbt)
// and crm (Python): each project's own login and verify login, its CSV source
// as two keys of the Job storage Secret with the store's endpoint and region,
// and the API Secret continuo-api-crm.
var goldenSecretRoles = func() secretroles.Map {
	out := secretroles.Map{}
	for _, project := range []string{"sales", "crm"} {
		out[project] = secretroles.Project{
			Roles: map[model.SecretRole]secretroles.Mapping{
				model.SecretRoleWarehouse:       {Secret: "warehouse-" + project},
				model.SecretRoleWarehouseVerify: {Secret: "warehouse-verify-" + project},
				model.SecretRoleCSVSource: {Secret: "continuo-job-s3", //nolint:gosec // G101: the names of a Secret and its keys, never a value
					Keys: []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"},
						{Env: "AWS_SECRET_ACCESS_KEY", Key: "secret-access-key"}},
					Values: []secretroles.Value{{Env: "AWS_DEFAULT_REGION", Value: "us-east-1"},
						{Env: "S3_ENDPOINT_URL", Value: "http://minio:9000"}}},
			},
			APISecrets: []string{"continuo-api-crm"},
		}
	}
	return out
}()

// goldenCases are the names of the golden recipes: every <case>.recipe.json
// of goldenRecipeDir.
func goldenCases(t testing.TB) []string {
	t.Helper()
	paths, err := filepath.Glob(goldenRecipeDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths, "no golden recipe in %s", goldenRecipeDir)
	cases := make([]string, 0, len(paths))
	for _, p := range paths {
		cases = append(cases, strings.TrimSuffix(filepath.Base(p), ".recipe.json"))
	}
	return cases
}

func readGoldenRecipe(t testing.TB, name string) recipe.Recipe {
	t.Helper()
	raw, err := os.ReadFile(goldenRecipeDir + name + ".recipe.json") //nolint:gosec // G304: one of the golden recipes execution-controller's tests write.
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	return r
}

// The Job the worker builds from each golden recipe is its golden Job: the
// recipe's containers and scratch folders, the worker's stage-in step right
// after mask-setup when the recipe names inputs and its stage-out step last
// when it names outputs, the worker's label and notes, and the Restricted
// settings of each container's profile. Run the test with -update to write the
// golden Jobs again, and review the change.
func TestTheJobOfEachGoldenRecipeIsItsGoldenJob(t *testing.T) {
	for _, name := range goldenCases(t) {
		t.Run(name, func(t *testing.T) {
			job := k8sjobs.JobOf(goldenSettings(t), readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
			got, err := json.MarshalIndent(job, "", "  ")
			require.NoError(t, err)
			got = append(got, '\n')

			path := goldenJobDir + name + ".job.json"
			if *updateGolden {
				require.NoError(t, os.MkdirAll(goldenJobDir, 0o750))
				require.NoError(t, os.WriteFile(path, got, 0o600))
			}
			want, err := os.ReadFile(path) //nolint:gosec // G304: one of this test's own golden files.
			require.NoError(t, err, "run the test with -update to write %s", path)
			assert.Equal(t, string(want), string(got), "%s differs; run the test with -update and review the change", path)
		})
	}
}

// A Job and its pod each have a deadline. The pod's, which counts from the
// moment its machine took it, is the recipe's deadline: the start timeout and
// the container's own timeout. The Job's, which counts from its creation, is
// longer by the machine timeout, so the wait for a machine takes nothing from
// the pod's time. A dependents drop has no machine timeout: its Job ends as
// long after its creation as its recipe says, the wait included.
func TestAJobMayWaitForAMachineBesideTheTimeOfItsPod(t *testing.T) {
	const minute = int64(60)
	for name, want := range map[string]struct{ job, pod int64 }{
		"dbt-run":         {job: (60 + 15 + 60) * minute, pod: (15 + 60) * minute},
		"compile":         {job: (60 + 15 + 30) * minute, pod: (15 + 30) * minute},
		"schema-create":   {job: (60 + 15 + 5) * minute, pod: (15 + 5) * minute},
		"dependents-drop": {job: 30, pod: 30},
	} {
		r := readGoldenRecipe(t, name)
		job := k8sjobs.JobOf(goldenSettings(t), r, goldenAttempt, goldenIntent, goldenNow)
		require.NotNil(t, job.Spec.ActiveDeadlineSeconds, name)
		assert.Equal(t, want.job, *job.Spec.ActiveDeadlineSeconds, "%s: the Job's deadline", name)
		require.NotNil(t, job.Spec.Template.Spec.ActiveDeadlineSeconds, name)
		assert.Equal(t, want.pod, *job.Spec.Template.Spec.ActiveDeadlineSeconds, "%s: the pod's deadline", name)
	}
}

// The links of a Job's stage steps work until the Job's own deadline, the
// machine timeout included: a pod that waited its whole hour for a machine
// still stages its files in and out.
func TestTheLinksOfAJobsStageStepsWorkUntilTheJobsDeadline(t *testing.T) {
	settings := goldenSettings(t)
	job := k8sjobs.JobOf(settings, readGoldenRecipe(t, "compile-fix"), goldenAttempt, goldenIntent, goldenNow)
	deadline := goldenNow.Add(time.Duration(*job.Spec.ActiveDeadlineSeconds) * time.Second)
	links := 0
	for _, c := range slices.Concat(job.Spec.Template.Spec.InitContainers, job.Spec.Template.Spec.Containers) {
		if c.Name != recipe.StageInContainer && c.Name != recipe.StageOutContainer {
			continue
		}
		require.Equal(t, stage.Env, c.Env[0].Name)
		var files []stage.File
		require.NoError(t, json.Unmarshal([]byte(c.Env[0].Value), &files))
		for _, f := range files {
			links++
			_, token, found := strings.Cut(f.URL, filelink.Path)
			require.True(t, found, f.URL)
			_, err := settings.Steps.Links.Check(token, deadline.Add(-time.Second))
			require.NoError(t, err, "%s: %s", c.Name, f.ID)
			_, err = settings.Steps.Links.Check(token, deadline.Add(time.Second))
			require.ErrorIs(t, err, filelink.ErrExpired, "%s: %s", c.Name, f.ID)
		}
	}
	assert.NotZero(t, links, "the recipe names files")
}

// Every container of every Job the worker builds, the worker's own steps
// included, has a CPU request, a memory request and a memory limit, and no CPU
// limit unless an admin sets one.
func TestEveryContainerOfEveryJobHasASize(t *testing.T) {
	for _, name := range goldenCases(t) {
		job := k8sjobs.JobOf(goldenSettings(t), readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
		for _, c := range containersOf(job) {
			assert.Contains(t, c.Resources.Requests, corev1.ResourceCPU, "%s: %s", name, c.Name)
			assert.Contains(t, c.Resources.Requests, corev1.ResourceMemory, "%s: %s", name, c.Name)
			assert.Contains(t, c.Resources.Limits, corev1.ResourceMemory, "%s: %s", name, c.Name)
			assert.NotContains(t, c.Resources.Limits, corev1.ResourceCPU, "%s: %s", name, c.Name)
		}
	}
}

// A project's own compile size reaches the compile of that project only.
func TestAProjectsOwnSizeReachesOnlyItsJobsOfThatGroup(t *testing.T) {
	limit := func(name, project, container string) string {
		r := readGoldenRecipe(t, name)
		r.Job.Project = project
		for _, c := range containersOf(k8sjobs.JobOf(goldenSettings(t), r, goldenAttempt, goldenIntent, goldenNow)) {
			if c.Name == container {
				return c.Resources.Limits.Memory().String()
			}
		}
		return "no container " + container
	}
	assert.Equal(t, "4Gi", limit("compile", "sales", "compile"))
	assert.Equal(t, "2Gi", limit("compile", "crm", "compile"))
	assert.Equal(t, "1Gi", limit("dbt-run", "sales", "dbt-job"))
	assert.Equal(t, "256Mi", limit("compile", "sales", recipe.StageOutContainer))
}

func containersOf(job *batchv1.Job) []corev1.Container {
	return slices.Concat(job.Spec.Template.Spec.InitContainers, job.Spec.Template.Spec.Containers)
}

// Every Job the worker builds, and its pod, carries the worker's label and the
// Job network label, both naming the worker: the worker watches its Jobs by
// the one, and the Job network policy limits every pod that carries the other.
func TestEveryJobAndItsPodCarryTheJobNetworkLabel(t *testing.T) {
	settings := goldenSettings(t)
	for _, name := range goldenCases(t) {
		job := k8sjobs.JobOf(settings, readGoldenRecipe(t, name), "attempt-1", 1, goldenNow)
		for _, labels := range []map[string]string{job.Labels, job.Spec.Template.Labels} {
			assert.Equal(t, settings.WorkerID, labels[recipe.WorkerLabel], name)
			assert.Equal(t, settings.WorkerID, labels[recipe.JobNetworkLabel], name)
		}
	}
}

// Whatever a recipe asks for, the Job the worker builds from it keeps the
// worker's fixed rules: a Job in the worker's namespace that Kubernetes never
// retries, a pod with no host network, process or IPC namespace, no host port
// and no token for the Kubernetes API, whose only volumes are empty scratch
// folders with the worker's size limit, the Secrets of its roles, read-only, and
// a task's pod token, and whose every container runs under Kubernetes'
// Restricted settings (no privilege, no escalation, every capability dropped,
// the RuntimeDefault seccomp profile, a user other than root) in the working
// folder its image names.
func TestEveryGoldenRecipesJobKeepsTheWorkersFixedRules(t *testing.T) {
	settings := goldenSettings(t)
	for _, name := range goldenCases(t) {
		job := k8sjobs.JobOf(settings, readGoldenRecipe(t, name), "attempt-1", 1, goldenNow)
		spec := job.Spec.Template.Spec
		assert.Equal(t, "continuo-jobs", job.Namespace, name)
		require.NotNil(t, job.Spec.BackoffLimit, name)
		assert.Zero(t, *job.Spec.BackoffLimit, name)
		assert.False(t, spec.HostNetwork || spec.HostPID || spec.HostIPC, name)
		require.NotNil(t, spec.AutomountServiceAccountToken, name)
		assert.False(t, *spec.AutomountServiceAccountToken, name)
		for _, v := range spec.Volumes {
			if v.Secret != nil {
				require.NotNil(t, v.Secret.DefaultMode, "%s: volume %s", name, v.Name)
				assert.Equal(t, int32(0o444), *v.Secret.DefaultMode, "%s: volume %s", name, v.Name)
				for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
					for _, m := range c.VolumeMounts {
						assert.False(t, m.Name == v.Name && !m.ReadOnly, "%s: container %s mounts %s writable", name, c.Name, v.Name)
					}
				}
				continue
			}
			if v.Name == recipe.PodTokenVolume {
				// TestOnlyTheMainContainerOfATasksJobHasThePodToken says which
				// Jobs have it and what it is.
				continue
			}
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

// Every folder the worker mounts into a container beside the recipe's own
// scratch folders is at or under one of recipe.WorkerFolders. So recipe.Check
// refuses a recipe, and execution-controller a dbt-commands file, that would
// mount a folder in its place.
func TestEveryFolderTheWorkerItselfMountsIsOneOfTheWorkerFolders(t *testing.T) {
	mounts := 0
	for _, name := range goldenCases(t) {
		r := readGoldenRecipe(t, name)
		spec := k8sjobs.JobOf(goldenSettings(t), r, "attempt-1", 1, goldenNow).Spec.Template.Spec
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			for _, m := range c.VolumeMounts {
				if slices.Contains(r.Scratch, m.Name) {
					continue
				}
				mounts++
				assert.True(t, recipe.InWorkerFolder(m.MountPath), "%s: container %s mounts %s at %s", name, c.Name, m.Name, m.MountPath)
			}
		}
	}
	assert.NotZero(t, mounts, "no golden Job has a folder the worker itself mounts")
}
