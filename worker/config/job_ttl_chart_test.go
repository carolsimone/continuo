package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The chart's execution.jobTTLMinutes, and worker.jobTTLMinutes of the chart
// of the worker alone, accept the range the worker accepts and default to the
// worker's default, in the schema, the values and the helper that renders
// JOB_TTL_SECONDS (whose default a release without the key gets): a value a
// chart allows but the worker refused would render and then stop the worker at
// startup, and an install without the key would keep finished Jobs for another
// time than one that never set it.
func TestJobTTLRangeAndDefaultMatchTheChart(t *testing.T) {
	chart := filepath.Join("..", "..", "deploy", "continuo")
	rawSchema, err := os.ReadFile(filepath.Join(chart, "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Execution struct {
				Properties struct {
					JobTTLMinutes struct {
						Type    string `json:"type"`
						Minimum int    `json:"minimum"`
						Maximum int    `json:"maximum"`
					} `json:"jobTTLMinutes"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(rawSchema, &schema))
	bounds := schema.Properties.Execution.Properties.JobTTLMinutes
	assert.Equal(t, "integer", bounds.Type, "values.schema.json execution.jobTTLMinutes takes whole minutes")
	assert.Equal(t, minJobTTL, time.Duration(bounds.Minimum)*time.Minute, "values.schema.json minimum")
	assert.Equal(t, maxJobTTL, time.Duration(bounds.Maximum)*time.Minute, "values.schema.json maximum")

	rawValues, err := os.ReadFile(filepath.Join(chart, "values.yaml")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var values struct {
		Execution struct {
			JobTTLMinutes int `yaml:"jobTTLMinutes"`
		} `yaml:"execution"`
	}
	require.NoError(t, yaml.Unmarshal(rawValues, &values))
	assert.Equal(t, defaultJobTTL, time.Duration(values.Execution.JobTTLMinutes)*time.Minute, "values.yaml default")

	// Both charts render JOB_TTL_SECONDS with the library chart continuo-lib's
	// continuo.jobTTLSeconds, from their own block: the chart continuo's
	// execution, continuo-worker's worker. pkg/deploycheck's
	// TestTheWorkerChartsSharedValuesHaveTheMainChartsSchema holds
	// worker.jobTTLMinutes's schema and default to execution.jobTTLMinutes.
	rawLib, err := os.ReadFile(filepath.Join(chart, "charts", "continuo-lib", "templates", "_worker.tpl")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	helper := regexp.MustCompile(`(?s)define "continuo\.jobTTLSeconds".*?\$m := (\d+) -}}.*?\(lt \$m (\d+)\) \(gt \$m (\d+)\)`).
		FindStringSubmatch(string(rawLib))
	require.NotNil(t, helper, "continuo-lib defines continuo.jobTTLSeconds with a default and a range check")
	minutes := func(s string) time.Duration {
		n, err := strconv.Atoi(s)
		require.NoError(t, err)
		return time.Duration(n) * time.Minute
	}
	assert.Equal(t, defaultJobTTL, minutes(helper[1]), "continuo.jobTTLSeconds default")
	assert.Equal(t, minJobTTL, minutes(helper[2]), "continuo.jobTTLSeconds minimum")
	assert.Equal(t, maxJobTTL, minutes(helper[3]), "continuo.jobTTLSeconds maximum")
	for path, block := range map[string]string{
		filepath.Join(chart, "templates", "_helpers.tpl"):                                   `\(\.Values\.execution \| default dict\) "setting" "execution\.jobTTLMinutes"`,
		filepath.Join("..", "..", "deploy", "continuo-worker", "templates", "_helpers.tpl"): `\(\.Values\.worker \| default dict\) "setting" "worker\.jobTTLMinutes"`,
	} {
		raw, err := os.ReadFile(path) //nolint:gosec // G304: a fixed file of the repository's charts
		require.NoError(t, err)
		assert.Regexp(t, `include "continuo\.jobTTLSeconds" \(dict "block" `+block, string(raw), "%s renders JOB_TTL_SECONDS with continuo.jobTTLSeconds", path)
	}
}
