package k8s

import (
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func assertBaseHardening(t *testing.T, sc *corev1.SecurityContext) {
	t.Helper()
	require.NotNil(t, sc)
	require.NotNil(t, sc.AllowPrivilegeEscalation)
	assert.False(t, *sc.AllowPrivilegeEscalation)
	require.NotNil(t, sc.Capabilities)
	assert.Equal(t, []corev1.Capability{"ALL"}, sc.Capabilities.Drop)
}

func assertNonRoot(t *testing.T, sc *corev1.SecurityContext) {
	t.Helper()
	assertBaseHardening(t, sc)
	require.NotNil(t, sc.RunAsNonRoot)
	assert.True(t, *sc.RunAsNonRoot)
	require.NotNil(t, sc.RunAsUser)
	assert.Equal(t, int64(65532), *sc.RunAsUser)
}

func assertPodHardening(t *testing.T, spec corev1.PodSpec) {
	t.Helper()
	require.NotNil(t, spec.SecurityContext)
	require.NotNil(t, spec.SecurityContext.SeccompProfile)
	assert.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, spec.SecurityContext.SeccompProfile.Type)
}

func TestBuildPodSpecHardening(t *testing.T) {
	spec, err := buildPodSpec(JobParams{
		JobName: "j", TaskID: "t", ProjectName: "svc", SchemaName: "s",
		TableName: "tbl", Namespace: "default", ImageTag: "abc",
	}, []string{"dbt", "run"}, "")
	require.NoError(t, err)
	assertPodHardening(t, spec)
	// Team image: hardened, but the user is the team's choice (dbt image
	// contract) — runAsNonRoot must NOT be forced.
	assertBaseHardening(t, spec.Containers[0].SecurityContext)
	assert.Nil(t, spec.Containers[0].SecurityContext.RunAsNonRoot)
}

func TestBuildSeedBuildPodSpecHardening(t *testing.T) {
	p := validationParams()
	spec, err := buildSeedBuildPodSpec(p, []string{"dbt", "seed"}, "")
	require.NoError(t, err)
	assertPodHardening(t, spec)
	assertBaseHardening(t, spec.Containers[0].SecurityContext)
	assert.Nil(t, spec.Containers[0].SecurityContext.RunAsNonRoot)
}

func TestBuildValidationPodSpecHardening(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	spec, err := buildValidationPodSpec(p)
	require.NoError(t, err)
	assertPodHardening(t, spec)
	// continuo-python-runtime-<engine> is built non-root (uid 65532).
	assertNonRoot(t, spec.Containers[0].SecurityContext)
}

func TestBuildValidationPodSpecBuildFromSQLHardening(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromSQL)
	p.CandidateArtifactURI = "s3://bucket/candidate.sql"
	spec, err := buildValidationPodSpec(p)
	require.NoError(t, err)
	assertPodHardening(t, spec)
	// continuo-python-runtime-<engine> is built non-root (uid 65532).
	assertNonRoot(t, spec.Containers[0].SecurityContext)
}

func TestBuildCompilePodSpecHardening(t *testing.T) {
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")
	p := validationParams()
	p.ManifestS3URI = "s3://bucket/svc/rel/manifest.json"
	for _, overlay := range []string{"", "s3://bucket/svc/rel/source-overlay.tar.gz"} {
		p.SourceOverlayURI = overlay
		spec, err := buildCompilePodSpec(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
		require.NoError(t, err)
		assertPodHardening(t, spec)
		// A container of continuo's own images (the continuo-dbt setup step;
		// overlay, extras-script, the parse checks and upload of the s3-sidecar
		// image) is forced non-root. Every other container
		// (compile, compile-extras, and, since CandidateSchema is set, the
		// parse exports and rehearsals) runs the team image: base hardening
		// only.
		require.NotEmpty(t, spec.InitContainers)
		for _, c := range append(spec.InitContainers, spec.Containers...) {
			if c.Image == s3SidecarImage() || c.Name == continuoDbtSetupContainer {
				assertNonRoot(t, c.SecurityContext)
				continue
			}
			assertBaseHardening(t, c.SecurityContext)
			assert.Nil(t, c.SecurityContext.RunAsNonRoot, "container %s must not force runAsNonRoot", c.Name)
		}
	}
}
