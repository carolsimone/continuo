package deploycheck

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// e2eWorkerDeployScript is the one script that deploys the e2e suite's
// workers into the kind cluster: the tenant default's from
// tests/e2e/k8s/worker-deployment.yaml, and the second tenant's with the chart
// deploy/continuo-worker.
const e2eWorkerDeployScript = "tests/e2e/deploy-worker.sh"

// workerDeployCommand matches a command line that deploys an e2e worker: one
// that names the worker's manifest or the chart of the worker alone.
var workerDeployCommand = regexp.MustCompile(`worker-deployment\.yaml|deploy/continuo-worker`)

// The e2e workers are deployed by tests/e2e/deploy-worker.sh alone, and
// tests/e2e/provision-k8s-test-env.sh (make e2e-setup) runs it: a second copy
// of its steps drifts from it, as provision-k8s-test-env.sh's own copy did,
// whose worker never started. A comment may name the manifest; a command of
// any other script under tests/e2e may not.
func TestOnlyDeployWorkerShDeploysTheE2EWorkers(t *testing.T) {
	root := repoRoot(t)
	var scripts []string
	err := filepath.WalkDir(filepath.Join(root, "tests", "e2e"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".sh") {
			scripts = append(scripts, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk tests/e2e: %v", err)
	}
	for _, path := range scripts {
		rel, _ := filepath.Rel(root, path)
		if filepath.ToSlash(rel) == e2eWorkerDeployScript {
			continue
		}
		for i, line := range strings.Split(readRepoFile(t, rel), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			if workerDeployCommand.MatchString(line) {
				t.Errorf("%s:%d deploys an e2e worker (%s); run %s instead", rel, i+1, strings.TrimSpace(line), e2eWorkerDeployScript)
			}
		}
	}
	provision := readRepoFile(t, "tests", "e2e", "provision-k8s-test-env.sh")
	if !regexp.MustCompile(`(?m)^\s*bash "\$\{SCRIPT_DIR\}/deploy-worker\.sh"`).MatchString(provision) {
		t.Errorf("tests/e2e/provision-k8s-test-env.sh does not run %s", e2eWorkerDeployScript)
	}
}
