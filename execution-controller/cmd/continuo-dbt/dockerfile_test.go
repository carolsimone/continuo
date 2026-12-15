package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Dockerfile.continuo-dbt copies into its builder only the program's own
// folder and the packages of pkg and cmd/internal it imports, so the image rebuilds only when
// one of them changes: every package of pkg the program imports, directly or
// through another, must be one of those copies, or the image's build cannot
// find it, though a build in the Go workspace can.
func TestTheImageCopiesEveryPackageOfPkgTheProgramImports(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	dockerfile, err := os.ReadFile("../../Dockerfile.continuo-dbt")
	require.NoError(t, err)
	checked := 0
	for _, dep := range strings.Fields(string(out)) {
		for prefix, folder := range map[string]string{
			"github.com/carolsimone/continuo/pkg/":                               "pkg/",
			"github.com/carolsimone/continuo/execution-controller/cmd/internal/": "execution-controller/cmd/internal/",
		} {
			rel, ok := strings.CutPrefix(dep, prefix)
			if !ok {
				continue
			}
			checked++
			copied := "COPY " + folder + rel + "/ ./" + folder + rel + "/"
			assert.Contains(t, string(dockerfile), copied, "the program imports %s, which Dockerfile.continuo-dbt does not copy", dep)
		}
	}
	require.Positive(t, checked, "the program imports no package of pkg")
}
