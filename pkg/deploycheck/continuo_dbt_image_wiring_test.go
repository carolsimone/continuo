package deploycheck

import (
	"regexp"
	"strings"
	"testing"
)

// continuoDbtImageKey names the image the setup step of a dbt Job copies
// continuo-dbt from; execution-controller refuses to start without it.
const continuoDbtImageKey = "CONTINUO_DBT_IMAGE"

// The continuo-dbt image reaches execution-controller on every deployment
// path, and its configuration requires it: the chart's shared ConfigMap
// (continuo's continuo-dbt image at the chart's version; every component reads
// the ConfigMap, even when an install keeps its own components list), the
// execution-controller service in compose, the e2e cluster's
// execution-controller Deployment and execution-controller/config/config.go. A path without it would run an
// execution-controller that cannot start.
func TestContinuoDbtImageReachesEveryDeploymentPath(t *testing.T) {
	cm := readRepoFile(t, "deploy", "continuo", "templates", "configmap.yaml")
	if !strings.Contains(cm, "\n  "+continuoDbtImageKey+`: {{ include "continuo.image" (dict "root" . "name" "dbt") | quote }}`) {
		t.Errorf("templates/configmap.yaml does not set %s to continuo's continuo-dbt image", continuoDbtImageKey)
	}
	compose := readRepoFile(t, "docker-compose.yml")
	block := regexp.MustCompile(`(?ms)^  execution-controller:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
	if block == nil || !strings.Contains(block[1], "- "+continuoDbtImageKey+"=") {
		t.Errorf("docker-compose.yml service execution-controller does not set %s", continuoDbtImageKey)
	}
	e2e := readRepoFile(t, "tests", "e2e", "k8s", "execution-controller-deployment.yaml")
	if !strings.Contains(e2e, "- name: "+continuoDbtImageKey+"\n") {
		t.Errorf("tests/e2e/k8s/execution-controller-deployment.yaml does not set %s", continuoDbtImageKey)
	}
	if !strings.Contains(readRepoFile(t, "execution-controller", "config", "config.go"), `v.Require("`+continuoDbtImageKey+`")`) {
		t.Errorf("execution-controller/config/config.go does not require %s", continuoDbtImageKey)
	}
}
