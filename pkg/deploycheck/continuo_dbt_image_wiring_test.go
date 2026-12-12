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
// execution-controller service in compose, which the e2e suite runs too, and
// execution-controller/config/config.go. A path without it would run an
// execution-controller that cannot start. The worker knows the image as one of
// continuo's own by the reference execution-controller's recipes name it by, so
// the e2e cluster's worker Deployment and the compose worker name the very
// reference the compose execution-controller does.
func TestContinuoDbtImageReachesEveryDeploymentPath(t *testing.T) {
	cm := readRepoFile(t, "deploy", "continuo", "templates", "configmap.yaml")
	if !strings.Contains(cm, "\n  "+continuoDbtImageKey+`: {{ include "continuo.image" (dict "root" . "name" "dbt") | quote }}`) {
		t.Errorf("templates/configmap.yaml does not set %s to continuo's continuo-dbt image", continuoDbtImageKey)
	}
	compose := readRepoFile(t, "docker-compose.yml")
	setting := regexp.MustCompile(`(?m)^\s+- ` + continuoDbtImageKey + `=(\S+)\s*$`)
	composeImage := map[string]string{}
	for _, svc := range []string{"execution-controller", "worker"} {
		block := regexp.MustCompile(`(?ms)^  ` + regexp.QuoteMeta(svc) + `:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
		if block == nil {
			t.Errorf("docker-compose.yml has no service %s", svc)
			continue
		}
		m := setting.FindStringSubmatch(block[1])
		if m == nil {
			t.Errorf("docker-compose.yml service %s does not set %s", svc, continuoDbtImageKey)
			continue
		}
		composeImage[svc] = m[1]
	}
	if ec, w := composeImage["execution-controller"], composeImage["worker"]; ec != "" && w != "" && ec != w {
		t.Errorf("docker-compose.yml: the worker's %s=%s is not the image execution-controller names, %s", continuoDbtImageKey, w, ec)
	}
	e2eWorker := regexp.MustCompile(`- name: ` + continuoDbtImageKey + `\n\s+value: "([^"]*)"`).
		FindStringSubmatch(readRepoFile(t, "tests", "e2e", "k8s", "worker-deployment.yaml"))
	switch {
	case e2eWorker == nil:
		t.Errorf("tests/e2e/k8s/worker-deployment.yaml does not set %s", continuoDbtImageKey)
	case composeImage["execution-controller"] != "" && e2eWorker[1] != imageByTag(composeImage["execution-controller"]):
		t.Errorf("tests/e2e/k8s/worker-deployment.yaml: the worker's %s=%s is not the image the compose execution-controller names, %s",
			continuoDbtImageKey, e2eWorker[1], composeImage["execution-controller"])
	}
	if !strings.Contains(readRepoFile(t, "execution-controller", "config", "config.go"), `v.Require("`+continuoDbtImageKey+`")`) {
		t.Errorf("execution-controller/config/config.go does not require %s", continuoDbtImageKey)
	}
}

// composeDefault matches a compose value that names an image by the digest
// the developer's .env holds, ${KEY_BY_DIGEST:-<image by tag>}.
var composeDefault = regexp.MustCompile(`^\$\{[A-Z0-9_]+:-([^}]+)\}$`)

// imageByTag is the image a compose value names by tag: the default of a
// value that names it by the digest .env holds, else the value itself. The
// e2e manifests name continuo's images by tag, and the scripts that apply
// them name each by the same recorded digest (registry_pin_refs).
func imageByTag(v string) string {
	if m := composeDefault.FindStringSubmatch(v); m != nil {
		return m[1]
	}
	return v
}
