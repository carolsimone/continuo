package recipes

import (
	"errors"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each Job names the size group of what it runs: a task the group of its
// node's type, a release check's seed build and empty run, which run the
// project's own dbt, the dbt group, its compile the compile group, and every Job
// of the validation image alone the validation group.
func TestEveryRecipeNamesTheSizeGroupOfItsJob(t *testing.T) {
	want := map[string]pkgmodel.SizeGroup{
		"task": "dbt", "validation-dbt": "validation", "validation-python-csv": "validation", "validation-from-prod": "validation",
		"validation-seed-check": "validation", "seed-build": "dbt", "seed-build-fix": "dbt", "table-check": "validation",
		"empty-run-model": "dbt", "empty-run-snapshot": "dbt", "empty-run-fix": "dbt",
		"compile": "compile", "compile-fix": "compile",
		"schema-create": "validation", "schema-drop": "validation", "dependents-drop": "validation",
	}
	got := map[string]pkgmodel.SizeGroup{}
	for name, c := range recipesOfEveryMode(t, goldenBuilder()) {
		got[name] = c.r.Job.SizeGroup
	}
	assert.Equal(t, want, got)
}

// Every node type continuo builds has a size group for each operation a task
// can run on it, so a node type added to the vocabulary without one fails here.
func TestEveryTaskOfABuiltNodeTypeNamesASizeGroup(t *testing.T) {
	want := map[pkgmodel.NodeType]pkgmodel.SizeGroup{
		pkgmodel.NodeTypeDbtModel: "dbt", pkgmodel.NodeTypeDbtSeed: "dbt", pkgmodel.NodeTypeDbtSnapshot: "dbt",
		pkgmodel.NodeTypePythonNode: "python-node", pkgmodel.NodeTypePythonCsv: "python-csv", pkgmodel.NodeTypePythonApi: "python-api",
	}
	got := map[pkgmodel.NodeType]pkgmodel.SizeGroup{}
	for _, nodeType := range pkgmodel.BuiltNodeTypes() {
		spec := goldenDbtRun(t)
		if nodeType.IsPython() {
			spec = goldenPythonRun(t)
		}
		for _, op := range pkgmodel.Operations() {
			spec.NodeType, spec.Operation = string(nodeType), string(op)
			plan, err := goldenBuilder().TaskRecipe(spec)
			if errors.Is(err, pkgevents.ErrPermanent) {
				continue // the operation does not apply to the node type
			}
			require.NoError(t, err, "%s %s", nodeType, op)
			if first, ok := got[nodeType]; ok {
				assert.Equal(t, first, plan.Recipe.Job.SizeGroup, "%s %s", nodeType, op)
			}
			got[nodeType] = plan.Recipe.Job.SizeGroup
		}
	}
	assert.Equal(t, want, got)
}

// Every mode whose Job the worker runs has a size group, so a mode added
// without one fails here, and a mode without one writes no recipe.
func TestEveryModeTheWorkerRunsHasASizeGroup(t *testing.T) {
	for _, mode := range model.WorkerModes() {
		group, err := sizeGroupOf(mode, pkgmodel.NodeTypeDbtModel)
		require.NoError(t, err, mode)
		assert.True(t, group.IsValid(), "%s: %q", mode, group)
	}
	_, err := sizeGroupOf("another", pkgmodel.NodeTypeDbtModel)
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
	_, err = sizeGroupOf(model.ModeProduction, pkgmodel.NodeTypeUnknownExternal)
	require.ErrorIs(t, err, pkgevents.ErrPermanent)
}
