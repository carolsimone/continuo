package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The chart's worker.kubeClientQPS and worker.kubeClientBurst accept the
// range the worker accepts and default to the worker's defaults, in the
// schema, the values and the helpers of the library chart continuo-lib that
// render WORKER_KUBE_CLIENT_QPS and WORKER_KUBE_CLIENT_BURST (whose defaults a
// release without the keys gets): a value the chart allows but the worker
// refused would render and then stop the worker at startup. The chart
// continuo-worker holds the same schema and defaults
// (TestTheWorkerChartsSharedValuesHaveTheMainChartsSchema in pkg/deploycheck).
func TestKubeClientRateLimitRangeAndDefaultMatchTheChart(t *testing.T) {
	type bounds struct {
		Type    string `json:"type"`
		Minimum int    `json:"minimum"`
		Maximum int    `json:"maximum"`
	}
	chart := filepath.Join("..", "..", "deploy", "continuo")
	rawSchema, err := os.ReadFile(filepath.Join(chart, "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					QPS   bounds `json:"kubeClientQPS"`
					Burst bounds `json:"kubeClientBurst"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(rawSchema, &schema))
	w := schema.Properties.Worker.Properties
	assert.Equal(t, bounds{"integer", minKubeClientQPS, maxKubeClientQPS}, w.QPS, "values.schema.json worker.kubeClientQPS")
	assert.Equal(t, bounds{"integer", minKubeClientBurst, maxKubeClientBurst}, w.Burst, "values.schema.json worker.kubeClientBurst")

	rawValues, err := os.ReadFile(filepath.Join(chart, "values.yaml")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var values struct {
		Worker struct {
			QPS   int `yaml:"kubeClientQPS"`
			Burst int `yaml:"kubeClientBurst"`
		} `yaml:"worker"`
	}
	require.NoError(t, yaml.Unmarshal(rawValues, &values))
	assert.Equal(t, []int{DefaultKubeClientQPS, DefaultKubeClientBurst}, []int{values.Worker.QPS, values.Worker.Burst}, "values.yaml defaults")

	rawLib, err := os.ReadFile(filepath.Join(chart, "charts", "continuo-lib", "templates", "_worker.tpl")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	for key, def := range map[string]int{"kubeClientQPS": DefaultKubeClientQPS, "kubeClientBurst": DefaultKubeClientBurst} {
		helper := regexp.MustCompile(`(?s)define "continuo\.worker\.` + key + `".*?dig "` + key + `" (\d+)`).FindStringSubmatch(string(rawLib))
		require.NotNil(t, helper, "continuo-lib defines continuo.worker.%s with a default", key)
		n, err := strconv.Atoi(helper[1])
		require.NoError(t, err)
		assert.Equal(t, def, n, "continuo.worker.%s default", key)
	}
}
