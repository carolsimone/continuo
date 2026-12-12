package k8sjobs_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// roleSettings map two projects: sales has its own login, its CSV source's
// two keys with the store's endpoint and region, and one API Secret; finance
// has only its own login.
func roleSettings(t *testing.T) k8sjobs.Settings {
	s := goldenSettings(t)
	s.Rules.SecretRoles = secretroles.Map{
		"sales": {
			Roles: map[model.SecretRole]secretroles.Mapping{
				model.SecretRoleWarehouse: {Secret: "warehouse-sales"},
				model.SecretRoleCSVSource: {Secret: "job-s3",
					Keys: []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"},
						{Env: "AWS_SECRET_ACCESS_KEY", Key: "secret-access-key"}},
					Values: []secretroles.Value{{Env: "AWS_DEFAULT_REGION", Value: "eu-central-1"},
						{Env: "S3_ENDPOINT_URL", Value: "https://s3.example.com"}}},
			},
			APISecrets: []string{"continuo-api-fx"},
		},
		"finance": {Roles: map[model.SecretRole]secretroles.Mapping{model.SecretRoleWarehouse: {Secret: "warehouse-finance"}}},
	}
	return s
}

// pythonCSV is a python-csv node's recipe: one container of the project's
// image with the API Secret, the warehouse login and the CSV source.
func pythonCSV(project string) recipe.Recipe {
	return recipe.Recipe{Version: recipe.Version,
		Job: recipe.Job{Name: "prod-sales-orders-csv", Kind: recipe.KindTask, Project: project, StartTimeoutSeconds: 900, DeadlineSeconds: 3600},
		Containers: []recipe.Container{{Name: "python-job", Image: "registry.acme.com/sales@" + digestOf("4be1"),
			Env: []recipe.EnvVar{{Name: "TABLE_NAME", Value: "orders_csv"}},
			Roles: []recipe.Role{{Name: model.SecretRoleAPISecret, Secret: "continuo-api-fx"}, {Name: model.SecretRoleWarehouse},
				{Name: model.SecretRoleCSVSource}},
			Profile: recipe.ProfileBaseWritableRoot}}}
}

func digestOf(prefix string) string {
	d := "sha256:" + prefix
	for len(d) < len("sha256:")+64 {
		d += "c0ffee"
	}
	return d[:len("sha256:")+64]
}

// Each role becomes the environment of the Secret its project maps it to: a
// role mapped without keys is the whole Secret (envFrom), in the recipe's
// order, so the warehouse login listed after an API Secret wins a key both
// hold; a role mapped with keys gives the container only those keys, each by
// reference, and its plain values; the container's own values come last, so
// no mapping overrides one the recipe sets. The worker writes only names.
func TestEachRoleBecomesTheEnvironmentOfItsProjectsSecret(t *testing.T) {
	job := k8sjobs.JobOf(roleSettings(t), pythonCSV("sales"), "attempt-1", 1, goldenNow)
	c := job.Spec.Template.Spec.Containers[0]
	assert.Equal(t, []corev1.EnvFromSource{
		{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "continuo-api-fx"}}},
		{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "warehouse-sales"}}},
	}, c.EnvFrom)
	assert.Equal(t, []corev1.EnvVar{
		{Name: "AWS_ACCESS_KEY_ID", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "job-s3"}, Key: "access-key-id"}}},
		{Name: "AWS_SECRET_ACCESS_KEY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "job-s3"}, Key: "secret-access-key"}}},
		{Name: "AWS_DEFAULT_REGION", Value: "eu-central-1"},
		{Name: "S3_ENDPOINT_URL", Value: "https://s3.example.com"},
		{Name: "TABLE_NAME", Value: "orders_csv"},
	}, c.Env)
}

// The same role of two projects is two Secrets: each project's Jobs get their
// own login.
func TestTwoProjectsGetTheirOwnSecretsForOneRole(t *testing.T) {
	r := pythonCSV("finance")
	r.Containers[0].Roles = []recipe.Role{{Name: model.SecretRoleWarehouse}}
	job := k8sjobs.JobOf(roleSettings(t), r, "attempt-1", 1, goldenNow)
	require.Len(t, job.Spec.Template.Spec.Containers[0].EnvFrom, 1)
	assert.Equal(t, "warehouse-finance", job.Spec.Template.Spec.Containers[0].EnvFrom[0].SecretRef.Name)
}
