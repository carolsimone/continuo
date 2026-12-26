package deploycheck

import (
	"regexp"
	"strings"
	"testing"
)

// tenantQuotaKeys are the environment keys the chart's execution.tenantQuotas
// reaches execution-controller through: each tenant's default file streams at
// once, file bytes a second, and bytes of live output and live numbers a second,
// and the tenants with a quota of their own, as JSON.
var tenantQuotaKeys = []string{
	"TENANT_FILE_STREAMS",
	"TENANT_FILE_BYTES_PER_SECOND",
	"TENANT_OUTPUT_BYTES_PER_SECOND",
	"TENANT_QUOTAS",
}

// The tenants' quotas reach execution-controller on every deployment path,
// and its configuration reads them: the chart's shared ConfigMap (rendered
// from execution.tenantQuotas), which every component Deployment of the chart
// reads whole, the execution-controller service in compose (which the e2e
// suite runs too) and execution-controller/config/config.go. Their minimums,
// maximum and defaults are pinned to the chart's by
// TestTenantQuotasMatchTheChart in execution-controller/config.
func TestTenantQuotasReachEveryDeploymentPath(t *testing.T) {
	cm := readRepoFile(t, "deploy", "continuo", "templates", "configmap.yaml")
	if !strings.Contains(cm, `{{- $quotas := include "continuo.execution.tenantQuotas" . | fromJson }}`) {
		t.Error("templates/configmap.yaml does not read execution.tenantQuotas through continuo.execution.tenantQuotas")
	}
	chartDeployment := readRepoFile(t, "deploy", "continuo", "templates", "deployment.yaml")
	if !regexp.MustCompile(`envFrom:\s*\n\s*- configMapRef:\s*\n\s*name: \{\{ include "continuo\.configMapName" \$ \}\}`).MatchString(chartDeployment) {
		t.Error("templates/deployment.yaml does not read the shared ConfigMap, which carries the tenants' quotas")
	}
	compose := readRepoFile(t, "docker-compose.yml")
	block := regexp.MustCompile(`(?ms)^  execution-controller:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
	config := readRepoFile(t, "execution-controller", "config", "config.go")
	for _, key := range tenantQuotaKeys {
		if !regexp.MustCompile(`(?m)^  ` + key + `: \{\{ \$quotas\.\w+ \| `).MatchString(cm) {
			t.Errorf("templates/configmap.yaml does not set %s from execution.tenantQuotas", key)
		}
		if block == nil || !strings.Contains(block[1], "- "+key+"=") {
			t.Errorf("docker-compose.yml service execution-controller does not set %s", key)
		}
		if !strings.Contains(config, `"`+key+`"`) {
			t.Errorf("execution-controller/config/config.go does not read %s", key)
		}
	}
}
