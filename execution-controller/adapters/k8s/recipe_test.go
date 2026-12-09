package k8s

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// secretKeyEnv is an environment value, called name, that Kubernetes reads
// from one key of a Secret.
func secretKeyEnv(name, secret, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Key: key}}}
}

// podSpecWithEnv is a one-container pod spec whose container sets env.
func podSpecWithEnv(env ...corev1.EnvVar) corev1.PodSpec {
	spec := jobPodSpec()
	spec.Containers = []corev1.Container{{Name: "python-job", Image: "acme/crm@sha256:aa",
		ImagePullPolicy: corev1.PullIfNotPresent, Env: env, SecurityContext: baseProfileWritableRoot()}}
	return spec
}

// An environment value read from one key of a Secret becomes a secret key of
// the recipe, named by the Secret and the key, after the plain values.
func TestRecipeFromPodSpecNamesASecretKeyByItsSecretAndKey(t *testing.T) {
	r, err := recipeFromPodSpec(podSpecWithEnv(
		corev1.EnvVar{Name: "NODE_ID", Value: "analytics.churn"},
		secretKeyEnv("AWS_ACCESS_KEY_ID", "continuo-job-s3", "s3-access-key-id"),
	))
	require.NoError(t, err)
	assert.Equal(t, []recipe.EnvVar{{Name: "NODE_ID", Value: "analytics.churn"}}, r.Main().Env)
	assert.Equal(t, []recipe.SecretKey{{Env: "AWS_ACCESS_KEY_ID", Secret: "continuo-job-s3", Key: "s3-access-key-id"}}, //nolint:gosec // G101: names of a Secret and its key, not a value
		r.Main().SecretKeys)
}

// An environment value a recipe cannot hold, or one whose place in the
// worker's Job would differ, is a fault of the adapter: the recipe is refused
// as permanent rather than written without it.
func TestRecipeFromPodSpecRefusesAnEnvironmentValueARecipeCannotHold(t *testing.T) {
	optional := secretKeyEnv("AWS_ACCESS_KEY_ID", "continuo-job-s3", "id")
	yes := true
	optional.ValueFrom.SecretKeyRef.Optional = &yes
	configMap := corev1.EnvVar{Name: "REGION", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}, Key: "region"}}}
	field := corev1.EnvVar{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}
	for name, env := range map[string][]corev1.EnvVar{
		"an optional Secret key":             {optional},
		"a ConfigMap key":                    {configMap},
		"a field of the pod":                 {field},
		"a plain value after a Secret key":   {secretKeyEnv("AWS_ACCESS_KEY_ID", "continuo-job-s3", "id"), {Name: "NODE_ID", Value: "x"}},
		"a Secret key that also has a value": {func() corev1.EnvVar { e := secretKeyEnv("AWS_ACCESS_KEY_ID", "s", "k"); e.Value = "v"; return e }()},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := recipeFromPodSpec(podSpecWithEnv(env...))
			assert.ErrorIs(t, err, errNotARecipe)
		})
	}
}
