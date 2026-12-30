package checks_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
)

var objects = checks.Objects{IdentitySecret: "worker-identity", RegistrationSecret: "worker-registration", PolicyConfigMap: "continuo-worker-policy",
	SettingsConfigMap: "continuo-worker-settings"}

func TestTheWorkerNeedsWhatItDoesInItsNamespace(t *testing.T) {
	var got []string
	for _, a := range checks.Needed(objects) {
		got = append(got, a.String())
	}
	assert.Equal(t, []string{
		"create jobs", "get jobs", "list jobs", "watch jobs", "patch jobs", "delete jobs",
		"get pods", "list pods", "watch pods", "get pods/log",
		"get secret worker-identity", "update secret worker-identity", "get secret worker-registration",
		"get configmap continuo-worker-policy", "list configmap continuo-worker-policy", "watch configmap continuo-worker-policy",
		"get configmap continuo-worker-settings", "list configmap continuo-worker-settings", "watch configmap continuo-worker-settings",
		"list resourcequotas",
	}, got)
	assert.Equal(t, "batch", checks.Needed(objects)[0].Group)
}

func TestEachMissingPermissionIsNamedWithTheNamespace(t *testing.T) {
	needed := checks.Needed(objects)
	allowed := make([]bool, len(needed))
	for i := range allowed {
		allowed[i] = true
	}
	assert.Empty(t, checks.PermissionsProblem("analytics", needed, allowed))
	allowed[0], allowed[5] = false, false
	assert.Equal(t, "cannot create jobs, delete jobs in namespace analytics", checks.PermissionsProblem("analytics", needed, allowed))
}

func TestTheQuotaLeavesRoomForTheJobCapacityBesideOtherWorkloads(t *testing.T) {
	assert.Empty(t, checks.QuotaProblem(nil, 50), "no ResourceQuota, no limit")
	assert.Empty(t, checks.QuotaProblem([]checks.Quota{{Name: "team", Resource: "pods", Hard: 60, Used: 30, Own: 25}}, 50),
		"the worker's own pods leave room for its own Jobs")
	assert.Equal(t, "the ResourceQuota team allows 10 pods, and 3 are used by other workloads; the worker offers a Job capacity of 50",
		checks.QuotaProblem([]checks.Quota{{Name: "team", Resource: "pods", Hard: 10, Used: 3}}, 50))
	assert.Equal(t, "the ResourceQuota jobs allows 20 Jobs, and 0 are used by other workloads; the worker offers a Job capacity of 50",
		checks.QuotaProblem([]checks.Quota{{Name: "jobs", Resource: "count/jobs.batch", Hard: 20, Used: 4, Own: 4}}, 50))
}

func TestTheImagesJobRunsEachImageAtOnceWithNoSecret(t *testing.T) {
	im := checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}
	r := checks.ImagesJob(im)
	assert.Len(t, r.Containers, 3)
	for _, c := range r.Containers {
		assert.False(t, c.Init, "%s starts beside the others", c.Name)
		assert.Empty(t, c.Roles)
		assert.Equal(t, recipe.ProfileNonroot, c.Profile)
	}
	// The worker's and continuo-dbt's images run a Job's own steps, so the check
	// asks a machine for the room of one validation, not of three.
	assert.Equal(t, []string{"stage-in", "mask-setup", "validation"},
		[]string{r.Containers[0].Name, r.Containers[1].Name, r.Containers[2].Name})
	assert.Equal(t, []string{"worker", "stage-in"}, r.Containers[0].Command)
	assert.Equal(t, []recipe.EnvVar{{Name: checks.StageFilesEnv, Value: "[]"}}, r.Containers[0].Env)
	assert.Equal(t, recipe.MaskInstallCommand("/continuo-bin"), r.Containers[1].Command)
	assert.Equal(t, []string{"continuo-runtime", "--version"}, r.Containers[2].Command)

	assert.Empty(t, checks.ImagesProblem(checks.JobOutcome{Containers: []checks.ContainerOutcome{
		{Name: "stage-in", Ended: true}, {Name: "mask-setup", Ended: true}, {Name: "validation", Ended: true}}}))
	assert.Equal(t, "cannot pull or start v@sha256:3: ErrImagePull: unauthorized; d@sha256:2 did not run: its container mask-setup exited 1: no such file",
		checks.ImagesProblem(checks.JobOutcome{Containers: []checks.ContainerOutcome{
			{Name: "stage-in", Image: im.Worker, Ended: true},
			{Name: "validation", Image: im.Validation, Waiting: "ErrImagePull: unauthorized"},
			{Name: "mask-setup", Image: im.ContinuoDbt, Ended: true, ExitCode: 1, Message: "starting\nno such file\n"}}}))
	assert.Equal(t, "the images check's Job did not start a container within 2m0s",
		checks.ImagesProblem(checks.JobOutcome{Problem: "did not start a container within 2m0s"}))
}

// Every check Job names the size group validation, so an admin sets the limits of
// all of them with one setting.
func TestEveryCheckJobNamesTheValidationSizeGroup(t *testing.T) {
	images := checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}
	plan := checks.PlanWarehouse(checks.Warehouse{Tenant: "acme", WorkerID: "worker", Engine: "postgres", Images: images}, []checks.Login{
		{Uses: []checks.Use{{Project: "sales", Role: model.SecretRoleWarehouse}}}, {Uses: []checks.Use{{Project: "crm", Role: model.SecretRoleWarehouse}}}})
	for name, r := range map[string]recipe.Recipe{"images": checks.ImagesJob(images), "network": checks.NetworkJob(checks.Network{Image: "w@sha256:1"}),
		"create": plan.CreateJob(), "login": plan.LoginJob(0, true), "drop": plan.DropJob()} {
		assert.Equal(t, model.SizeGroupValidation, r.Job.SizeGroup, name)
	}
}
