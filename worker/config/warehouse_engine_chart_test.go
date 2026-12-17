package config_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The chart renders validation.engine only for the engines in the list of
// its continuo.validation.image helper, and puts it on the shared ConfigMap
// as WAREHOUSE_ENGINE, which the worker reads: the engines the worker knows
// are exactly those, so the chart never installs an engine the worker would
// refuse to start on, and the worker knows no engine the chart cannot run.
func TestTheWorkersEnginesAreTheCharts(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "charts", "continuo-lib", "templates", "_common.tpl")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	helper := regexp.MustCompile(`(?s)define "continuo\.validation\.image".*?\$supported := list ((?:"[a-z]+" ?)+)`).FindSubmatch(raw)
	require.NotNil(t, helper, "the continuo.validation.image helper lists its engines")
	var chart []string
	for _, quoted := range strings.Fields(string(helper[1])) {
		chart = append(chart, strings.Trim(quoted, `"`))
	}
	assert.Equal(t, chart, checks.Engines())
	configMap, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "templates", "configmap.yaml")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	assert.Contains(t, string(configMap), "WAREHOUSE_ENGINE: {{ .Values.validation.engine", "the shared ConfigMap gives the worker the engine")
}
