package k8s

import (
	"testing"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

// The legs whose plans the tests read, by the name legPlanOf takes.
const (
	validationLeg = "validation"
	seedBuildLeg  = "seed_build"
	compileLeg    = "compile"
)

// legPlanOf is the plan of the leg kind for p, with c's commands, as
// LegRecipe builds it.
func legPlanOf(c *K8sClient, kind string, p ValidationJobParams) (legPlan, error) {
	switch kind {
	case seedBuildLeg:
		return buildSeedBuildPodSpec(p, c.commands.SeedBuildCommand(p.ProjectName, p.TableName, p.CandidateSchema),
			c.commands.PartialParsePath(p.ProjectName))
	case compileLeg:
		return buildCompilePodSpec(p, c.commands.CompileCommand(p.ProjectName), c.commands.ParseCommand(p.ProjectName))
	default:
		return buildValidationPodSpec(p)
	}
}

// legJobOf is the pod of the leg kind for p, as a Job's template holds it,
// for the tests that read a leg's pod.
func legJobOf(t *testing.T, c *K8sClient, kind string, p ValidationJobParams) *batchv1.Job {
	t.Helper()
	plan, err := legPlanOf(c, kind, p)
	require.NoError(t, err)
	return &batchv1.Job{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: plan.spec}}}
}

// legErr is why the leg kind cannot be planned for p, nil when it can.
func legErr(c *K8sClient, kind string, p ValidationJobParams) error {
	_, err := legPlanOf(c, kind, p)
	return err
}

// validationPodOf, seedBuildPodOf and compilePodOf are the pods of the
// plans buildValidationPodSpec, buildSeedBuildPodSpec and buildCompilePodSpec
// lay out, for the tests that read only a leg's pod.
func validationPodOf(p ValidationJobParams) (corev1.PodSpec, error) {
	plan, err := buildValidationPodSpec(p)
	return plan.spec, err
}

func seedBuildPodOf(p ValidationJobParams, command []string, partialParsePath string) (corev1.PodSpec, error) {
	plan, err := buildSeedBuildPodSpec(p, command, partialParsePath)
	return plan.spec, err
}

func compilePodOf(p ValidationJobParams, compileArgv, parseArgv []string) (corev1.PodSpec, error) {
	plan, err := buildCompilePodSpec(p, compileArgv, parseArgv)
	return plan.spec, err
}
