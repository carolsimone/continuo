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

// The chart's execution.jobTTLMinutes accepts the range the worker accepts
// and defaults to the worker's default, in its schema, its values and the
// helper that renders JOB_TTL_SECONDS (whose default a release without the key
// gets): a value the chart allows but the worker refused would render and
// then stop the worker at startup, and an install without the key would keep
// finished Jobs for another time than one that never set it.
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

	rawHelpers, err := os.ReadFile(filepath.Join(chart, "templates", "_helpers.tpl")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	helper := regexp.MustCompile(`(?s)define "continuo\.execution\.jobTTLSeconds".*?\$m := (\d+) -}}.*?\(lt \$m (\d+)\) \(gt \$m (\d+)\)`).
		FindStringSubmatch(string(rawHelpers))
	require.NotNil(t, helper, "_helpers.tpl defines continuo.execution.jobTTLSeconds with a default and a range check")
	minutes := func(s string) time.Duration {
		n, err := strconv.Atoi(s)
		require.NoError(t, err)
		return time.Duration(n) * time.Minute
	}
	assert.Equal(t, defaultJobTTL, minutes(helper[1]), "_helpers.tpl default")
	assert.Equal(t, minJobTTL, minutes(helper[2]), "_helpers.tpl minimum")
	assert.Equal(t, maxJobTTL, minutes(helper[3]), "_helpers.tpl maximum")
}
