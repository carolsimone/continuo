package k8sjobs_test

import (
	"slices"
	"strings"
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
// reference, and its plain values; the container's own values come after them,
// so no mapping overrides one the recipe sets, and the address of the worker's
// telemetry port comes last. The worker writes only names.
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
		{Name: "CONTINUO_NODE_TELEMETRY_URL", Value: goldenTelemetryURL},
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

// Each role's Secret is also mounted, read-only, where mask reads the values
// it masks (recipe.Role.SecretsFolder): the whole Secret for a role mapped
// without keys, only the mapped keys for one mapped with keys, and no plain
// value. The worker writes only the Secret's name. A container without a
// role gets no Secret volume.
func TestEachRolesSecretIsMountedReadOnlyWhereMaskReadsIt(t *testing.T) {
	r := pythonCSV("sales")
	r.Containers = append([]recipe.Container{{Name: "prep", Init: true, Image: "ghcr.io/carolsimone/continuo-s3-sidecar@" + digestOf("5ca1"),
		Command: []string{"true"}, Profile: recipe.ProfileNonroot}}, r.Containers...)
	job := k8sjobs.JobOf(roleSettings(t), r, "attempt-1", 1, goldenNow)
	spec := job.Spec.Template.Spec
	readable := int32(0o444)
	var secrets []corev1.Volume
	for _, v := range spec.Volumes {
		if v.Secret != nil {
			secrets = append(secrets, v)
		}
	}
	assert.Equal(t, []corev1.Volume{
		{Name: recipe.SecretVolumePrefix + "0", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{ //nolint:gosec // G101: the name of a Secret, never a value
			SecretName: "continuo-api-fx", DefaultMode: &readable}}},
		{Name: recipe.SecretVolumePrefix + "1", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: "warehouse-sales", DefaultMode: &readable}}},
		{Name: recipe.SecretVolumePrefix + "2", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: "job-s3", DefaultMode: &readable,
			Items: []corev1.KeyToPath{{Key: "access-key-id", Path: "access-key-id"}, {Key: "secret-access-key", Path: "secret-access-key"}}}}},
	}, secrets)
	mounts := slices.DeleteFunc(slices.Clone(spec.Containers[0].VolumeMounts), func(m corev1.VolumeMount) bool {
		return !strings.HasPrefix(m.Name, recipe.SecretVolumePrefix)
	})
	assert.Equal(t, []corev1.VolumeMount{
		{Name: recipe.SecretVolumePrefix + "0", MountPath: "/continuo/secrets/api_secret/continuo-api-fx", ReadOnly: true},
		{Name: recipe.SecretVolumePrefix + "1", MountPath: "/continuo/secrets/warehouse", ReadOnly: true},
		{Name: recipe.SecretVolumePrefix + "2", MountPath: "/continuo/secrets/csv_source", ReadOnly: true},
	}, mounts)
	require.Len(t, spec.InitContainers, 1)
	assert.Empty(t, spec.InitContainers[0].VolumeMounts, "a container without a role mounts no Secret")
	for _, v := range secrets {
		assert.Regexp(t, `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, v.Name, "a volume name is a DNS label")
	}
}

// Two containers with one role share one Secret volume.
func TestTwoContainersWithOneRoleShareItsSecretVolume(t *testing.T) {
	r := pythonCSV("finance")
	r.Containers[0].Roles = []recipe.Role{{Name: model.SecretRoleWarehouse}}
	check := r.Containers[0]
	check.Name, check.Init = "dependents-check", true
	r.Containers = append([]recipe.Container{check}, r.Containers...)
	spec := k8sjobs.JobOf(roleSettings(t), r, "attempt-1", 1, goldenNow).Spec.Template.Spec
	secretVolumes := 0
	for _, v := range spec.Volumes {
		if v.Secret != nil {
			secretVolumes++
		}
	}
	assert.Equal(t, 1, secretVolumes)
	mount := corev1.VolumeMount{Name: recipe.SecretVolumePrefix + "0", MountPath: "/continuo/secrets/warehouse", ReadOnly: true}
	assert.Contains(t, spec.InitContainers[0].VolumeMounts, mount)
	assert.Contains(t, spec.Containers[0].VolumeMounts, mount)
}

// The worker's extra masking patterns (WORKER_MASK_PATTERNS) reach each
// container with a role, as the JSON list mask reads; a container without a
// role, and a worker with no pattern, set none.
func TestTheExtraMaskingPatternsReachEachContainerWithARole(t *testing.T) {
	s := roleSettings(t)
	s.MaskPatterns = []string{`tok-[0-9a-f]{32}`, `acct=\d+`}
	r := pythonCSV("sales")
	r.Containers = append([]recipe.Container{{Name: "prep", Init: true, Image: "ghcr.io/carolsimone/continuo-s3-sidecar@" + digestOf("5ca1"),
		Command: []string{"true"}, Profile: recipe.ProfileNonroot}}, r.Containers...)
	spec := k8sjobs.JobOf(s, r, "attempt-1", 1, goldenNow).Spec.Template.Spec
	assert.Contains(t, spec.Containers[0].Env, corev1.EnvVar{Name: recipe.MaskPatternsEnv, Value: `["tok-[0-9a-f]{32}","acct=\\d+"]`})
	for _, e := range spec.InitContainers[0].Env {
		assert.NotEqual(t, recipe.MaskPatternsEnv, e.Name)
	}
	spec = k8sjobs.JobOf(roleSettings(t), r, "attempt-1", 1, goldenNow).Spec.Template.Spec
	for _, e := range spec.Containers[0].Env {
		assert.NotEqual(t, recipe.MaskPatternsEnv, e.Name, "no pattern, no value")
	}
}
