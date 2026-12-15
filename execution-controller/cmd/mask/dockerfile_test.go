package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Dockerfile.continuo-dbt builds mask beside continuo-dbt, and copies into
// its builder only the programs' own folders and the packages they import:
// every package of pkg and of cmd/internal mask imports, directly or through
// another, must be one of those copies, or the image's build cannot find it,
// though a build in the Go workspace can.
func TestTheImageBuildsMaskWithEveryPackageItImports(t *testing.T) {
	raw, err := os.ReadFile("../../Dockerfile.continuo-dbt")
	require.NoError(t, err)
	dockerfile := string(raw)
	assert.Contains(t, dockerfile, "COPY execution-controller/cmd/mask/ ./execution-controller/cmd/mask/")
	assert.Contains(t, dockerfile, "-o /app/bin/mask ./cmd/mask")
	assert.Contains(t, dockerfile, "COPY --from=builder --chmod=755 /app/bin/mask /mask")

	out, err := exec.Command("go", "list", "-deps", ".").Output()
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
			assert.Contains(t, dockerfile, "COPY "+folder+rel+"/ ./"+folder+rel+"/", "mask imports %s, which Dockerfile.continuo-dbt does not copy", dep)
		}
	}
	require.Positive(t, checked, "mask imports no package of pkg or cmd/internal")
}
