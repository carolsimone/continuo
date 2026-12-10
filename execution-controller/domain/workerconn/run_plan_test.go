package workerconn_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
)

func planOf(out recipe.File, place workerconn.FilePlace) workerconn.RunPlan {
	return workerconn.RunPlan{Recipe: recipe.Recipe{Outputs: []recipe.File{out}},
		Files: map[string]workerconn.FilePlace{out.ID: place}}
}

// An output kept in a folder, whose members are stored each as an object of
// its own, has a place that ends in /; an input is never kept so.
func TestARunPlanKeepsOnlyAnOutputInAFolderThatEndsInASlash(t *testing.T) {
	out := recipe.File{ID: "compiled-code", Scratch: "shared", Name: "compiled-code.tar"}
	assert.NoError(t, planOf(out, workerconn.FilePlace{Location: "s3://b/p/r/compiled/", Output: true, Folder: true}).Check())
	assert.Error(t, planOf(out, workerconn.FilePlace{Location: "s3://b/p/r/compiled", Output: true, Folder: true}).Check(),
		"a folder's place ends in /")

	in := workerconn.RunPlan{Recipe: recipe.Recipe{Inputs: []recipe.File{{ID: "overlay", Scratch: "shared", Name: "overlay.tar.gz"}}},
		Files: map[string]workerconn.FilePlace{"overlay": {Location: "s3://b/p/r/", Folder: true}}}
	assert.Error(t, in.Check(), "an input is never kept in a folder")
}
