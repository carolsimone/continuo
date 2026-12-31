package deploycheck

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A build cache only makes the next build faster, so a cache the registry or
// GitHub does not take must not fail the build of an image that is already
// built and pushed. scripts/check-stack-images.sh holds docker-bake.hcl to the
// same rule.
func TestAFailedBuildCacheExportFailsNoWorkflow(t *testing.T) {
	dir := filepath.Join(repoRoot(t), ".github", "workflows")
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	checked := 0
	for _, file := range files {
		for i, line := range strings.Split(readRepoFile(t, ".github", "workflows", file.Name()), "\n") {
			setting, isExport := strings.CutPrefix(strings.TrimSpace(line), "cache-to:")
			if !isExport {
				continue
			}
			checked++
			if !strings.Contains(setting, "ignore-error=true") {
				t.Errorf("%s:%d stores a build cache with %q: add ignore-error=true, or a failed export fails the build", file.Name(), i+1, strings.TrimSpace(setting))
			}
		}
	}
	if checked == 0 {
		t.Fatal("no workflow has a cache-to line: the check read nothing")
	}
}
