package deploycheck

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The images of the Go components copy pkg/ before they compile, and Docker
// runs every later step again when a copied file changed. This package holds
// tests alone, which no image runs, so .dockerignore leaves it out: a change
// here compiles no component again. A file that is not a test could be one an
// image needs, so it has no place in this package.
func TestImagesLeaveDeploycheckOut(t *testing.T) {
	const ignored = "pkg/deploycheck/"
	if !slices.Contains(strings.Split(readRepoFile(t, ".dockerignore"), "\n"), ignored) {
		t.Errorf(".dockerignore has no line %q: a change to a test of this package compiles every Go component's image again", ignored)
	}
	files, err := os.ReadDir(filepath.Join(repoRoot(t), "pkg", "deploycheck"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), "_test.go") {
			t.Errorf("pkg/deploycheck/%s is not a Go test file, and .dockerignore leaves this package out of every image", f.Name())
		}
	}
}
