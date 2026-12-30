package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The chart's worker.maxJobSize takes exactly the names and the values
// ParseMaxJobSize reads: a setting the chart allowed and the worker refused
// would keep the worker from every new Run. The chart continuo-worker holds the
// same schema and defaults (TestTheWorkerChartsSharedValuesHaveTheMainChartsSchema
// in pkg/deploycheck), and the library chart checks the values with the helper
// TestTheChartsJobSizesAreTheWorkers compares.
func TestTheChartsMaxJobSizeIsTheWorkers(t *testing.T) {
	type object struct {
		AdditionalProperties json.RawMessage `json:"additionalProperties"`
		Properties           map[string]struct {
			Ref                  string          `json:"$ref"`
			Pattern              string          `json:"pattern"`
			Maximum              float64         `json:"maximum"`
			AdditionalProperties json.RawMessage `json:"additionalProperties"`
		} `json:"properties"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Definitions struct {
			MaxJobSize object `json:"maxJobSize"`
		} `json:"definitions"`
		Properties struct {
			Worker struct {
				Properties struct {
					MaxJobSize object `json:"maxJobSize"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))

	setting := schema.Properties.Worker.Properties.MaxJobSize
	assert.JSONEq(t, "false", string(setting.AdditionalProperties))
	require.Len(t, setting.Properties, 2)
	assert.Equal(t, "#/definitions/maxJobSize", setting.Properties[maxForEveryProject].Ref)
	assert.JSONEq(t, `{"$ref": "#/definitions/maxJobSize"}`, string(setting.Properties[maxForOneProject].AdditionalProperties))

	amounts := schema.Definitions.MaxJobSize
	assert.JSONEq(t, "false", string(amounts.AdditionalProperties))
	require.Len(t, amounts.Properties, 2)
	assert.Equal(t, JobCPUPattern, amounts.Properties["cpu"].Pattern)
	assert.InDelta(t, float64(MaxJobCPU)/1000, amounts.Properties["cpu"].Maximum, 0)
	assert.Equal(t, JobMemoryPattern, amounts.Properties["memory"].Pattern)
}

// The maximum values.yaml gives is the one a worker with no setting uses.
func TestTheChartsDefaultMaxJobSizeIsTheBuiltInOne(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.yaml")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var values struct {
		Worker struct {
			MaxJobSize map[string]any `yaml:"maxJobSize"`
		} `yaml:"worker"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &values))
	require.NotEmpty(t, values.Worker.MaxJobSize)
	got, err := ParseMaxJobSize([]byte(mustJSON(t, values.Worker.MaxJobSize)))
	require.NoError(t, err)
	assert.Equal(t, jobsize.DefaultMax(), got)
}
