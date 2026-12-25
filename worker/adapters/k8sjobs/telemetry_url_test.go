package k8sjobs_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

// telemetryURLs returns, for each container of the Job's pod that has the
// address of the telemetry port, the value Kubernetes gives it: the last one
// of that name.
func telemetryURLs(job *batchv1.Job) map[string]string {
	out := map[string]string{}
	spec := job.Spec.Template.Spec
	for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		for _, e := range c.Env {
			if e.Name == "CONTINUO_NODE_TELEMETRY_URL" {
				out[c.Name] = e.Value
			}
		}
	}
	return out
}

// The worker asks for mask's telemetry process in the main container of a
// task's Job, with the address of its own telemetry port, and in no other
// container: an init container of that Job, a Job of another kind and a check
// Job have no such address, so mask starts no telemetry process there.
func TestOnlyTheMainContainerOfATasksJobHasTheTelemetryPortsAddress(t *testing.T) {
	settings := goldenSettings(t)
	tasks := 0
	for _, name := range goldenCases(t) {
		r := readGoldenRecipe(t, name)
		job := k8sjobs.JobOf(settings, r, "attempt-1", 1, goldenNow)
		if r.Job.Kind != recipe.KindTask {
			assert.Empty(t, telemetryURLs(job), "%s, a Job of kind %s", name, r.Job.Kind)
			continue
		}
		tasks++
		assert.Equal(t, map[string]string{r.Main().Name: "http://worker.continuo:8101"}, telemetryURLs(job), name)
	}
	assert.NotZero(t, tasks, "no golden recipe is a task's")

	plan := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "worker", Images: goldenImages}, checks.Logins(goldenSecretRoles))
	for name, r := range map[string]recipe.Recipe{"images": checks.ImagesJob(goldenImages), "create": plan.CreateJob(), "login": plan.LoginJob(0, true)} {
		assert.Empty(t, telemetryURLs(k8sjobs.CheckJobOf(settings, r, "worker-check-"+name, goldenNow)), "the check Job %s", name)
	}
}

// The address is the worker's own whatever the mapping of a secret role puts
// under its name: mask sends the pod token there.
func TestNoSecretRoleReplacesTheTelemetryPortsAddress(t *testing.T) {
	settings := goldenSettings(t)
	r := readGoldenRecipe(t, "dbt-run")
	settings.Rules.SecretRoles = secretroles.Map{r.Job.Project: {Roles: map[model.SecretRole]secretroles.Mapping{
		model.SecretRoleWarehouse: {Secret: "warehouse-sales", Keys: []secretroles.Key{{Env: "POSTGRES_PASSWORD", Key: "password"}},
			Values: []secretroles.Value{{Env: "CONTINUO_NODE_TELEMETRY_URL", Value: "http://elsewhere:4318"}}},
	}}}
	job := k8sjobs.JobOf(settings, r, "attempt-1", 1, goldenNow)
	require.Contains(t, job.Spec.Template.Spec.Containers[0].Env, corev1.EnvVar{Name: "CONTINUO_NODE_TELEMETRY_URL", Value: "http://elsewhere:4318"})
	assert.Equal(t, map[string]string{"dbt-job": "http://worker.continuo:8101"}, telemetryURLs(job))
}
