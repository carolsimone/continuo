package deploycheck

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

// queryListDaysKey is the environment key the chart's nodeTelemetry.queryListDays
// reaches run-controller through.
const queryListDaysKey = "NODE_TELEMETRY_QUERY_LIST_DAYS"

// The task settings, the machine timeout, and how long the query lists of tasks'
// attempts are kept, reach every process that acts on them: the chart's shared
// ConfigMap, and run-controller, execution-controller and agent-remediation in
// compose, where the e2e suite runs them too.
func TestTaskSettingsReachEveryDeploymentPath(t *testing.T) {
	cm := readRepoFile(t, "deploy", "continuo", "templates", "configmap.yaml")
	for _, key := range []string{"TASK_MAX_RETRIES", pkgconfig.TaskTimeoutEnvKey, pkgconfig.JobMachineTimeoutEnvKey, queryListDaysKey} {
		if !strings.Contains(cm, key+":") {
			t.Errorf("templates/configmap.yaml does not set %s", key)
		}
	}
	compose := readRepoFile(t, "docker-compose.yml")
	for svc, keys := range map[string][]string{
		"run-controller":       {"TASK_MAX_RETRIES", pkgconfig.TaskTimeoutEnvKey, queryListDaysKey},
		"execution-controller": {pkgconfig.TaskTimeoutEnvKey, pkgconfig.JobMachineTimeoutEnvKey},
		"agent-remediation":    {pkgconfig.JobMachineTimeoutEnvKey},
	} {
		block := regexp.MustCompile(`(?ms)^  ` + regexp.QuoteMeta(svc) + `:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
		for _, key := range keys {
			if block == nil || !strings.Contains(block[1], key+"=") {
				t.Errorf("docker-compose.yml service %q does not set %s", svc, key)
			}
		}
	}
}

// The chart's runs.taskTimeoutHours is the range the components accept, in
// hours: a value the chart allows but a component refused would render and then
// stop the component at startup.
func TestTaskTimeoutRangeMatchesTheChart(t *testing.T) {
	var schema struct {
		Properties struct {
			Runs struct {
				Properties struct {
					TaskTimeoutHours struct {
						Minimum int `json:"minimum"`
						Maximum int `json:"maximum"`
					} `json:"taskTimeoutHours"`
				} `json:"properties"`
			} `json:"runs"`
		} `json:"properties"`
	}
	if err := json.Unmarshal([]byte(readRepoFile(t, "deploy", "continuo", "values.schema.json")), &schema); err != nil {
		t.Fatal(err)
	}
	got := schema.Properties.Runs.Properties.TaskTimeoutHours
	if min := time.Duration(got.Minimum) * time.Hour; min != pkgconfig.MinTaskTimeout {
		t.Errorf("runs.taskTimeoutHours minimum = %v, the components accept from %v", min, pkgconfig.MinTaskTimeout)
	}
	if max := time.Duration(got.Maximum) * time.Hour; max != pkgconfig.MaxTaskTimeout {
		t.Errorf("runs.taskTimeoutHours maximum = %v, the components accept up to %v", max, pkgconfig.MaxTaskTimeout)
	}
}

// Both components read the task timeout through the shared loader, so they
// accept the same range.
func TestTaskTimeoutComponentsLoadItThroughPkgConfig(t *testing.T) {
	for _, svc := range []string{"run-controller", "execution-controller"} {
		if !strings.Contains(readRepoFile(t, svc, "config", "config.go"), "pkgconfig.LoadTaskTimeout(v)") {
			t.Errorf("%s/config/config.go does not read %s through pkgconfig.LoadTaskTimeout", svc, pkgconfig.TaskTimeoutEnvKey)
		}
	}
}
