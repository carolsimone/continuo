package deploycheck

import (
	"regexp"
	"strings"
	"testing"
)

// jobTTLKey is the environment key the chart's execution.jobTTLMinutes reaches
// the worker through, in seconds: how long the worker keeps a finished Job once
// execution-controller stored its exit record.
const jobTTLKey = "JOB_TTL_SECONDS"

// The finished-Job TTL reaches the worker on every deployment path, and its
// configuration reads it: the chart's shared ConfigMap (rendered from
// execution.jobTTLMinutes), which the worker Deployment of the library chart
// continuo-lib reads whole, the ConfigMap of the chart of the worker alone
// (rendered from worker.jobTTLMinutes), the worker service in compose, the e2e cluster's worker Deployment and
// worker/config/config.go. Its range and default are pinned to the chart's by
// TestJobTTLRangeAndDefaultMatchTheChart in worker/config.
func TestJobTTLReachesEveryDeploymentPath(t *testing.T) {
	cm := readRepoFile(t, "deploy", "continuo", "templates", "configmap.yaml")
	if !strings.Contains(cm, "\n  "+jobTTLKey+`: {{ include "continuo.execution.jobTTLSeconds" . | quote }}`) {
		t.Errorf("templates/configmap.yaml does not set %s from execution.jobTTLMinutes", jobTTLKey)
	}
	chartWorker := readRepoFile(t, "deploy", "continuo", "charts", "continuo-lib", "templates", "_worker-objects.tpl")
	if !regexp.MustCompile(`envFrom:\s*\n\s*- configMapRef:\s*\n\s*name: \{\{ include "continuo\.configMapName" \. \}\}`).MatchString(chartWorker) {
		t.Errorf("charts/continuo-lib/templates/_worker-objects.tpl does not have the worker read its chart's ConfigMap, which carries %s", jobTTLKey)
	}
	workerChartCM := readRepoFile(t, "deploy", "continuo-worker", "templates", "configmap.yaml")
	if !strings.Contains(workerChartCM, "\n  "+jobTTLKey+`: {{ include "continuo.worker.jobTTLSeconds" . | quote }}`) {
		t.Errorf("deploy/continuo-worker/templates/configmap.yaml does not set %s from worker.jobTTLMinutes", jobTTLKey)
	}
	compose := readRepoFile(t, "docker-compose.yml")
	block := regexp.MustCompile(`(?ms)^  worker:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
	if block == nil || !strings.Contains(block[1], "- "+jobTTLKey+"=") {
		t.Errorf("docker-compose.yml service worker does not set %s", jobTTLKey)
	}
	e2e := readRepoFile(t, "tests", "e2e", "k8s", "worker-deployment.yaml")
	if !strings.Contains(e2e, "- name: "+jobTTLKey+"\n") {
		t.Errorf("tests/e2e/k8s/worker-deployment.yaml does not set %s", jobTTLKey)
	}
	if !strings.Contains(readRepoFile(t, "worker", "config", "config.go"), `"`+jobTTLKey+`"`) {
		t.Errorf("worker/config/config.go does not read %s", jobTTLKey)
	}
}
