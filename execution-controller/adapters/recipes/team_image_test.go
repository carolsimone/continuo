package recipes

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

const teamDigest = "sha256:65536553655365536553655365536553655365536553655365536553655365aa"

// A task whose release named its project's image digest runs the image by
// digest, under the install's registry prefix; the tag is not part of the name.
func TestTaskRecipe_ADbtTaskWithAnImageDigestRunsTheImageByDigest(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("DOCKERHUB_USERNAME", "localhost:5001")
	spec := attemptSpec(pkg_model.NodeTypeDbtModel, "3f9c2a7e1b0d")
	spec.ImageDigest = teamDigest

	plan, err := testBuilder().TaskRecipe(spec)
	require.NoError(t, err)

	assert.Equal(t, "localhost:5001/service-1@"+teamDigest, containerNamed(t, plan.Recipe, "dbt-job").Image)
}

// A task whose release named no digest runs the image by its tag.
func TestTaskRecipe_ADbtTaskWithoutAnImageDigestRunsTheImageByTag(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("DOCKERHUB_USERNAME", "localhost:5001")

	plan, err := testBuilder().TaskRecipe(attemptSpec(pkg_model.NodeTypeDbtModel, "3f9c2a7e1b0d"))
	require.NoError(t, err)

	assert.Equal(t, "localhost:5001/service-1:3f9c2a7e1b0d", containerNamed(t, plan.Recipe, "dbt-job").Image)
}

// A Python node's image_tag is its whole image reference; with a digest the
// Job runs the repository that reference names, by digest. A registry's port
// is not mistaken for a tag.
func TestTaskRecipe_APythonTaskWithAnImageDigestRunsItsRepositoryByDigest(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("DOCKERHUB_USERNAME", "ignored-for-python")
	for ref, want := range map[string]string{
		"ghcr.io/acme/marketing-py:12-abc1234":            "ghcr.io/acme/marketing-py@" + teamDigest,
		"localhost:5001/continuo-e2e-py-probe:23f3d7b67a": "localhost:5001/continuo-e2e-py-probe@" + teamDigest,
		"registry.local:5000/team/py@sha256:" + "00" + "11223344556677889900aabbccddeeff00112233445566778899aabbccdd": "registry.local:5000/team/py@" + teamDigest,
	} {
		t.Run(ref, func(t *testing.T) {
			spec := attemptSpec(pkg_model.NodeTypePythonNode, ref)
			spec.ImageDigest = teamDigest

			plan, err := testBuilder().TaskRecipe(spec)
			require.NoError(t, err)

			assert.Equal(t, want, plan.Recipe.Main().Image)
		})
	}
}

// A digest that is not sha256: followed by 64 lowercase hex digits can never
// name an image, so the recipe is refused for good.
func TestTaskRecipe_AMalformedImageDigestIsRefusedForGood(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	for _, nodeType := range []pkg_model.NodeType{pkg_model.NodeTypeDbtModel, pkg_model.NodeTypePythonNode} {
		t.Run(string(nodeType), func(t *testing.T) {
			spec := attemptSpec(nodeType, "ghcr.io/acme/py:1")
			spec.ImageDigest = "sha256:abc"

			_, err := testBuilder().TaskRecipe(spec)

			require.ErrorIs(t, err, pkgevents.ErrPermanent)
			assert.Contains(t, err.Error(), "sha256:abc")
		})
	}
}

// The compile leg of a release whose project's image has a digest runs every
// team-image container of its recipe by that digest.
func TestLegRecipe_EveryTeamImageContainerOfACompileRunsTheImageByDigest(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

	plan, err := testBuilder().LegRecipe(model.ModeCompile, deploy.ValidationJobSpec{
		JobName: "compile-core-rel-1", ReleaseID: "rel-1", NodeID: "core", ProjectName: "core",
		ImageTag: "abc123", ImageDigest: teamDigest, CandidateSchema: "_candidate_rel_1",
		ManifestS3URI:       "s3://continuo/core/rel-1/manifest.json",
		ParseProdS3URI:      "s3://continuo/core/parse-cache/abc123/partial_parse.msgpack",
		ParseCandidateS3URI: "s3://continuo/core/rel-1/partial_parse.candidate.msgpack",
	})
	require.NoError(t, err)

	checked := 0
	for _, c := range plan.Recipe.Containers {
		switch c.Name {
		case "compile", "compile-extras", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal":
			checked++
			assert.Equal(t, "carolsimone/core@"+teamDigest, c.Image, c.Name)
		}
	}
	assert.Equal(t, 6, checked)
}

// The seed-build leg runs the team image by digest when the release named one.
func TestLegRecipe_ASeedBuildRunsTheTeamImageByDigest(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

	plan, err := testBuilder().LegRecipe(model.ModeSeedBuild, deploy.ValidationJobSpec{
		JobName: "seedbuild-fx", ReleaseID: "r", NodeID: "seed.core.fx", ProjectName: "core",
		SchemaName: "analytics", TableName: "fx", NodeType: string(pkg_model.NodeTypeDbtSeed),
		ImageTag: "abc123", ImageDigest: teamDigest, CandidateSchema: "_candidate_r",
	})
	require.NoError(t, err)
	assert.Equal(t, "carolsimone/core@"+teamDigest, plan.Recipe.Main().Image)
}
