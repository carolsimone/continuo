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
	out := recipe.File{ID: "compiled-code", Scratch: "shared", Name: "compiled-code.tar", Archive: true}
	assert.NoError(t, planOf(out, workerconn.FilePlace{Location: "s3://b/tenants/default/projects/p/r/compiled/", Output: true, Folder: true}).Check())
	assert.Error(t, planOf(out, workerconn.FilePlace{Location: "s3://b/p/r/compiled", Output: true, Folder: true}).Check(),
		"a folder's place ends in /")

	in := workerconn.RunPlan{Recipe: recipe.Recipe{Inputs: []recipe.File{{ID: "overlay", Scratch: "shared", Name: "overlay.tar.gz"}}},
		Files: map[string]workerconn.FilePlace{"overlay": {Location: "s3://b/p/r/", Folder: true}}}
	assert.Error(t, in.Check(), "an input is never kept in a folder")
}

// An output the worker stamps member by member is the one kept member by
// member in a folder, and the other way round: the worker's stamps and
// execution-controller's objects then name the same members.
func TestAnArchiveIsKeptInAFolderAndOnlyAnArchiveIs(t *testing.T) {
	archive := recipe.File{ID: "compiled-code", Scratch: "shared", Name: "compiled-code.tar", Archive: true}
	assert.Error(t, planOf(archive, workerconn.FilePlace{Location: "s3://b/p/r/compiled.tar", Output: true}).Check(),
		"an archive kept as one object would carry no member's stamp")
	plain := recipe.File{ID: "compiled-code", Scratch: "shared", Name: "compiled-code.tar"}
	assert.Error(t, planOf(plain, workerconn.FilePlace{Location: "s3://b/tenants/default/projects/p/r/compiled/", Output: true, Folder: true}).Check(),
		"members kept with no stamp of their own")
}
