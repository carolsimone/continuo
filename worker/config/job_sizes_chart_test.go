package config

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The chart's worker.jobSizes and worker.projectJobSizes name exactly the size
// groups the worker looks a Job up by, and take exactly the values it reads, in
// the schema and in the helper of the library chart continuo-lib that checks
// them: a setting the chart allowed and the worker refused would render and then
// stop the worker at startup. The chart continuo-worker holds the same schema
// and defaults (TestTheWorkerChartsSharedValuesHaveTheMainChartsSchema in
// pkg/deploycheck).
func TestTheChartsJobSizesAreTheWorkers(t *testing.T) {
	type quantity struct {
		Pattern string  `json:"pattern"`
		Maximum float64 `json:"maximum"`
	}
	type amounts struct {
		AdditionalProperties *bool `json:"additionalProperties"`
		Properties           struct {
			CPU    quantity `json:"cpu"`
			Memory quantity `json:"memory"`
		} `json:"properties"`
	}
	type groups struct {
		Properties map[string]struct {
			Ref string `json:"$ref"`
		} `json:"properties"`
	}
	chart := filepath.Join("..", "..", "deploy", "continuo")
	raw, err := os.ReadFile(filepath.Join(chart, "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Definitions struct {
			JobSize struct {
				Properties map[string]amounts `json:"properties"`
			} `json:"jobSize"`
		} `json:"definitions"`
		Properties struct {
			Worker struct {
				Properties struct {
					JobSizes        groups `json:"jobSizes"`
					ProjectJobSizes struct {
						AdditionalProperties groups `json:"additionalProperties"`
					} `json:"projectJobSizes"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))

	var vocabulary []string
	for _, g := range model.SizeGroups() {
		vocabulary = append(vocabulary, string(g))
	}
	w := schema.Properties.Worker.Properties
	assert.ElementsMatch(t, append([]string{defaultSize}, vocabulary...), slices.Collect(maps.Keys(w.JobSizes.Properties)), "worker.jobSizes")
	assert.ElementsMatch(t, vocabulary, slices.Collect(maps.Keys(w.ProjectJobSizes.AdditionalProperties.Properties)), "worker.projectJobSizes")
	for _, of := range []groups{w.JobSizes, w.ProjectJobSizes.AdditionalProperties} {
		for name, size := range of.Properties {
			assert.Equal(t, "#/definitions/jobSize", size.Ref, name)
		}
	}
	assert.ElementsMatch(t, []string{"requests", "limits"}, slices.Collect(maps.Keys(schema.Definitions.JobSize.Properties)))
	for part, a := range schema.Definitions.JobSize.Properties {
		assert.Equal(t, JobCPUPattern, a.Properties.CPU.Pattern, "%s.cpu", part)
		assert.InDelta(t, float64(MaxJobCPU)/1000, a.Properties.CPU.Maximum, 0, "%s.cpu", part)
		assert.Equal(t, JobMemoryPattern, a.Properties.Memory.Pattern, "%s.memory", part)
		require.NotNil(t, a.AdditionalProperties, part)
		assert.False(t, *a.AdditionalProperties, part)
	}

	lib, err := os.ReadFile(filepath.Join(chart, "charts", "continuo-lib", "templates", "_worker.tpl")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	limits := regexp.MustCompile(`define "continuo\.worker\.jobQuantityMaximums" -\}\}\n\{"cpu": (\d+), "memory": (\d+)\}`).FindSubmatch(lib)
	require.NotNil(t, limits, "continuo-lib defines continuo.worker.jobQuantityMaximums")
	assert.JSONEq(t, string(limits[1]), mustJSON(t, MaxJobCPU), "thousandths of a core")
	assert.JSONEq(t, string(limits[2]), mustJSON(t, MaxJobMemory), "bytes")
	var patterns []string
	for _, m := range regexp.MustCompile(`regexMatch ("[^"]+") \$text`).FindAllSubmatch(lib, -1) {
		pattern, err := strconv.Unquote(string(m[1]))
		require.NoError(t, err)
		patterns = append(patterns, pattern)
	}
	assert.Equal(t, []string{JobCPUPattern, JobMemoryPattern}, patterns, "how the helper reads a quantity")
}

// The sizes values.yaml gives are the ones a worker with no setting uses.
func TestTheChartsDefaultJobSizesAreTheBuiltInOnes(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.yaml")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var values struct {
		Worker struct {
			JobSizes        map[string]any `yaml:"jobSizes"`
			ProjectJobSizes map[string]any `yaml:"projectJobSizes"`
		} `yaml:"worker"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &values))
	require.NotEmpty(t, values.Worker.JobSizes)
	got, missing := sizesOf(t, mustJSON(t, values.Worker.JobSizes), mustJSON(t, values.Worker.ProjectJobSizes))
	require.Empty(t, missing)
	assert.Equal(t, jobsize.Defaults(), got)
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return string(raw)
}
