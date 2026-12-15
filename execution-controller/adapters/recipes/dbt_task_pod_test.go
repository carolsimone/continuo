package recipes

import (
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDbtTaskPod_CommandPerNodeType(t *testing.T) {
	tests := []struct {
		nodeType    pkg_model.NodeType
		tableName   string
		wantCommand []string
	}{
		{pkg_model.NodeTypeDbtModel, "orders", []string{"dbt", "run", "--select", "orders"}},
		{pkg_model.NodeTypeDbtSeed, "my_seed", []string{"dbt", "seed", "--select", "my_seed"}},
		{pkg_model.NodeTypeDbtSnapshot, "my_snap", []string{"dbt", "snapshot", "--select", "my_snap"}},
	}

	for _, tt := range tests {
		params := taskParams{
			NodeType:  tt.nodeType,
			TableName: tt.tableName,
			ImageTag:  "test-tag",
		}
		r, err := dbtTaskRecipe(params, tt.nodeType.Command(tt.tableName), "/project/target/partial_parse.msgpack")
		require.NoError(t, err)
		assert.Equal(t, []string{recipe.MaskSetupContainer, "dbt-job"}, containerNames(r.Containers))
		assert.Equal(t, maskedCommand(tt.wantCommand...), r.Main().Command,
			"NodeType %q should produce command %v", tt.nodeType, tt.wantCommand)
	}
}

// dbtTaskImage is the image of the dbt container of a run of the model t of
// project, its image tagged tag.
func dbtTaskImage(t *testing.T, project, tag string) string {
	t.Helper()
	r, err := dbtTaskRecipe(taskParams{ProjectName: project, ImageTag: tag, NodeType: pkg_model.NodeTypeDbtModel, TableName: "t"},
		pkg_model.NodeTypeDbtModel.Command("t"), "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	return r.Main().Image
}

func TestDbtTaskPod_ImageRef(t *testing.T) {
	t.Run("no DOCKERHUB_USERNAME uses project name directly", func(t *testing.T) {
		t.Setenv("DOCKERHUB_USERNAME", "")
		assert.Equal(t, "service-1:some-tag", dbtTaskImage(t, "service-1", "some-tag"))
	})

	t.Run("with DOCKERHUB_USERNAME each project gets its own image", func(t *testing.T) {
		t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
		assert.Equal(t, "carolsimone/service-1:latest", dbtTaskImage(t, "service-1", "latest"))
		assert.Equal(t, "carolsimone/service-2:latest", dbtTaskImage(t, "service-2", "latest"))
	})

	t.Run("with DOCKERHUB_USERNAME uses the params' ImageTag", func(t *testing.T) {
		t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
		assert.Equal(t, "carolsimone/service-1:v1.2.3", dbtTaskImage(t, "service-1", "v1.2.3"))
	})
}

func TestDbtTaskPod_UsesImageTagFromParams(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	assert.Equal(t, "service-1:abc123-1714300000", dbtTaskImage(t, "service-1", "abc123-1714300000"))
}

func TestDbtTaskPod_RefusesEmptyImageTag(t *testing.T) {
	params := taskParams{
		ProjectName: "service-1",
		ImageTag:    "",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "users",
	}
	_, err := dbtTaskPod(params, params.NodeType.Command(params.TableName), "/project/target/partial_parse.msgpack")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "image_tag missing")
	// Wrapping events.ErrPermanent lets the dispatcher classify this as
	// non-retryable and fail the attempt on its first try instead of
	// consuming the retry budget for a deterministically-bad input.
	assert.ErrorIs(t, err, events.ErrPermanent,
		"empty image_tag must wrap events.ErrPermanent so the dispatcher classifies it non-retryable")
}

// The production task's dbt container does not carry DBT_TARGET_SCHEMA: that
// variable routes a model's output to the candidate schema and is a release
// check's alone. With it unset, generate_schema_name resolves to the
// production schema.
func TestDbtTaskPod_NoCandidateSchemaEnv(t *testing.T) {
	r, err := dbtTaskRecipe(taskParams{
		ProjectName: "service-1",
		ImageTag:    "tag",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "users",
	}, pkg_model.NodeTypeDbtModel.Command("users"), "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.False(t, setsEnv(r.Main(), "DBT_TARGET_SCHEMA"),
		"a production task must not set the candidate output schema")
}
