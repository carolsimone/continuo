package config

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The maximum Job size is one for every project, in both values, and a
// project's own, in either or both, each written as a Job size's value is.
func TestTheWorkerReadsTheMaximumJobSize(t *testing.T) {
	for text, want := range map[string]model.MaxJobSizes{
		`{"default": {"cpu": "4", "memory": "8Gi"}, "projects": {}}`: {Default: model.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8 << 30}},
		`{"default": {"cpu": 0.5, "memory": "512Mi"}}`:               {Default: model.JobAmounts{CPUMillicores: 500, MemoryBytes: 512 << 20}},
		` {"projects": {"ml": {"memory": "64Gi"}, "sales": {"cpu": "250m", "memory": "1Gi"}, "crm": {}}, "default": {"cpu": "4", "memory": "8Gi"}}
`: {Default: model.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8 << 30}, Projects: map[string]model.JobAmounts{
			"ml": {MemoryBytes: 64 << 30}, "sales": {CPUMillicores: 250, MemoryBytes: 1 << 30}, "crm": {}}},
	} {
		got, err := ParseMaxJobSize([]byte(text))
		require.NoError(t, err, text)
		assert.Equal(t, want, got, text)
	}
}

// A maximum the worker cannot read is refused whole, naming the value: the
// worker never bounds a node by a maximum the admin did not write.
func TestAMaximumJobSizeTheWorkerCannotReadIsRefused(t *testing.T) {
	const whole = `"default": {"cpu": "4", "memory": "8Gi"}`
	for name, c := range map[string]struct{ text, want string }{
		"no JSON":           {`8Gi`, `not a JSON object of default and projects: invalid character 'G' after top-level value`},
		"nothing":           {``, `not a JSON object of default and projects: unexpected end of JSON input`},
		"null":              {`null`, `not a JSON object of default and projects: null`},
		"an unknown part":   {`{` + whole + `, "ml": {"memory": "64Gi"}}`, `"ml" is neither default nor projects`},
		"no default":        {`{"projects": {"ml": {"memory": "64Gi"}}}`, `default sets no cpu`},
		"no default CPU":    {`{"default": {"memory": "8Gi"}}`, `default sets no cpu`},
		"no default memory": {`{"default": {"cpu": 4}}`, `default sets no memory`},
		"memory that is no size": {`{"default": {"cpu": 4, "memory": "lots"}}`,
			`default.memory "lots" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi`},
		"a project's CPU that is no number": {`{` + whole + `, "projects": {"ml": {"cpu": "all"}}}`,
			`projects.ml.cpu "all" is no number of cores or thousandths of one up to 1000 cores, such as 0.5 or 500m`},
		"no memory at all":               {`{` + whole + `, "projects": {"ml": {"memory": "0"}}}`, `projects.ml.memory is 0, so no node could ask for any`},
		"an unknown value":               {`{` + whole + `, "projects": {"ml": {"disk": "1Gi"}}}`, `projects.ml: "disk" is neither cpu nor memory`},
		"null for a project":             {`{` + whole + `, "projects": {"ml": null}}`, `projects.ml is not a JSON object of cpu and memory`},
		"a size in place of a project's": {`{` + whole + `, "projects": {"ml": "64Gi"}}`, `projects.ml is not a JSON object of cpu and memory`},
		"null for the projects":          {`{` + whole + `, "projects": null}`, `projects is not a JSON object of projects to their maximums: null`},
		"a project with no name":         {`{` + whole + `, "projects": {"": {"memory": "64Gi"}}}`, `a project has no name`},
	} {
		_, err := ParseMaxJobSize([]byte(c.text))
		assert.EqualError(t, err, c.want, name)
	}
}
