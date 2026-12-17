package k8sjobs_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
)

// projectNote is the note on a Job that names the project whose secret roles
// the worker mapped for the Job's containers. The chart's admission policy
// reads it to know which Secrets the Job may get.
const projectNote = "continuo-worker/project"

// The Job of an attempt names the project whose secret roles the worker
// mapped: the task's own project for a dbt task, the Python project for a
// Python node. A recipe that names no project, whose containers carry no
// secret role, gives a Job that names none.
func TestTheJobOfAnAttemptNamesItsProject(t *testing.T) {
	settings := goldenSettings(t)
	cases := map[string]string{"dbt-run": "sales", "python-api": "crm", "schema-create": "sales"}
	for name, project := range cases {
		t.Run(name, func(t *testing.T) {
			job := k8sjobs.JobOf(settings, readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
			assert.Equal(t, project, job.Annotations[projectNote])
		})
	}

	r := readGoldenRecipe(t, "dbt-run")
	r.Job.Project = ""
	for i := range r.Containers {
		r.Containers[i].Roles = nil
	}
	job := k8sjobs.JobOf(settings, r, goldenAttempt, goldenIntent, goldenNow)
	assert.NotContains(t, job.Annotations, projectNote)
}

// A check Job of the warehouse check names the project whose login it signs
// in with, and the images check's Job, which carries no secret role and
// belongs to no project, names none.
func TestACheckJobNamesItsProjectWhenItHasOne(t *testing.T) {
	settings := goldenSettings(t)
	images := checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2", Validation: "v@sha256:3"}
	plan := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "worker", Images: images},
		checks.Logins(goldenSecretRoles))

	create := k8sjobs.CheckJobOf(settings, plan.CreateJob(), "worker-check-0123456789", time.Now())
	assert.Equal(t, "crm", create.Annotations[projectNote], "the first login in project order is crm's")

	imagesJob := k8sjobs.CheckJobOf(settings, checks.ImagesJob(images), "worker-check-9876543210", time.Now())
	assert.NotContains(t, imagesJob.Annotations, projectNote)
}
