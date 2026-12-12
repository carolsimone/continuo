package k8sjobs_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	psaapi "k8s.io/pod-security-admission/api"
	"k8s.io/pod-security-admission/policy"
)

// restrictedCheck returns why Kubernetes' own Pod Security admission refuses
// pod at the Restricted level of its latest version, and whether it admits
// it.
func restrictedCheck(t *testing.T, pod *corev1.PodTemplateSpec) (string, bool) {
	t.Helper()
	evaluator, err := policy.NewEvaluator(policy.DefaultChecks(), nil)
	require.NoError(t, err)
	restricted := psaapi.LevelVersion{Level: psaapi.LevelRestricted, Version: psaapi.LatestVersion()}
	result := policy.AggregateCheckResults(evaluator.EvaluatePod(restricted, &pod.ObjectMeta, &pod.Spec))
	return result.ForbiddenReason() + ": " + result.ForbiddenDetail(), result.Allowed
}

// The pod of the Job the worker builds from each golden recipe meets
// Kubernetes' Restricted Pod Security Standard, as Kubernetes' own Pod
// Security admission judges it, so a namespace that enforces the Restricted
// level admits every Job the worker creates: each kind of task, each release
// check leg, each schema Job and the dependents drop, with the worker's
// stage steps.
func TestThePodOfEachGoldenRecipesJobMeetsTheRestrictedPodSecurityStandard(t *testing.T) {
	for _, name := range goldenCases(t) {
		t.Run(name, func(t *testing.T) {
			job := k8sjobs.JobOf(goldenSettings(t), readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
			why, allowed := restrictedCheck(t, &job.Spec.Template)
			assert.True(t, allowed, "the pod breaks the Restricted standard: %s", why)
		})
	}
}

// The check refuses a pod that breaks the Restricted standard, so it is not
// one that admits every pod.
func TestTheRestrictedCheckRefusesAPodThatBreaksIt(t *testing.T) {
	job := k8sjobs.JobOf(goldenSettings(t), readGoldenRecipe(t, "dbt-run"), goldenAttempt, goldenIntent, goldenNow)
	escalate := true
	job.Spec.Template.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &escalate

	why, allowed := restrictedCheck(t, &job.Spec.Template)

	assert.False(t, allowed)
	assert.Contains(t, why, "allowPrivilegeEscalation")
}
