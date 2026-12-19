package deploycheck

import (
	"regexp"
	"strings"
	"testing"
)

// fileFolderLimitKey is the setting that gives the worker its file folder's
// limit, which it measures the folder against.
const fileFolderLimitKey = "WORKER_FILE_DIR_SIZE_LIMIT"

// The file folder's limit reaches the worker on every deployment path, since
// a worker without it does not start: the worker service in compose, and the
// e2e cluster's worker Deployment, as the same amount as the size limit of
// its file folder's emptyDir. Both charts render it from
// worker.files.diskSizeLimit beside the emptyDir's size limit, which
// scripts/install-test/lint-worker-chart.sh holds equal
// (assert-worker-chart.py --file-folder).
func TestTheFileFolderLimitReachesEveryDeploymentPath(t *testing.T) {
	compose := readRepoFile(t, "docker-compose.yml")
	block := regexp.MustCompile(`(?ms)^  worker:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
	if block == nil || !strings.Contains(block[1], "- "+fileFolderLimitKey+"=") {
		t.Errorf("docker-compose.yml service worker does not set %s", fileFolderLimitKey)
	}

	e2e := readRepoFile(t, "tests", "e2e", "k8s", "worker-deployment.yaml")
	setting := regexp.MustCompile(`- name: ` + fileFolderLimitKey + `\n\s+value: "([^"]+)"`).FindStringSubmatch(e2e)
	if setting == nil {
		t.Fatalf("tests/e2e/k8s/worker-deployment.yaml does not set %s", fileFolderLimitKey)
	}
	volume := regexp.MustCompile(`- name: worker-files\n\s+emptyDir:\n\s+sizeLimit: (\S+)`).FindStringSubmatch(e2e)
	if volume == nil {
		t.Fatal("tests/e2e/k8s/worker-deployment.yaml gives the worker no file folder emptyDir with a size limit")
	}
	if setting[1] != volume[1] {
		t.Errorf("tests/e2e/k8s/worker-deployment.yaml sets %s %s, but its file folder's size limit is %s", fileFolderLimitKey, setting[1], volume[1])
	}
}
