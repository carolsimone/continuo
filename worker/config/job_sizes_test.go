package config

import (
	"testing"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func n(v int64) *int64 { return &v }

// sizesOf are the Job sizes the two settings give, and what the worker says of
// them at start.
func sizesOf(t *testing.T, groups, projects string) (jobsize.Settings, []string) {
	t.Helper()
	t.Setenv("WORKER_JOB_SIZES", groups)
	t.Setenv("WORKER_PROJECT_JOB_SIZES", projects)
	v := &pkgconfig.Validator{}
	return jobSizes(v), v.Missing()
}

// wholeDefault is a default size with the three values every Job needs.
const wholeDefault = `"default": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"memory": "1Gi"}}`

// CPU is a number of cores or thousandths of one, memory a whole number of a
// unit Kubernetes knows; a value a size does not name is not set, so it is
// looked up in the next one.
func TestTheWorkerReadsTheJobSizes(t *testing.T) {
	got, missing := sizesOf(t, `{`+wholeDefault+`, "compile": {"requests": {"cpu": 0.5, "memory": "512Mi"}, "limits": {"cpu": "2", "memory": "2G"}}}`,
		`{"sales": {"compile": {"limits": {"memory": "4Gi"}}, "python-api": {}}}`)
	require.Empty(t, missing)
	assert.Equal(t, jobsize.Settings{
		Default: jobsize.Size{CPURequest: n(250), MemoryRequest: n(256 << 20), MemoryLimit: n(1 << 30)},
		Groups: map[model.SizeGroup]jobsize.Size{
			model.SizeGroupCompile: {CPURequest: n(500), CPULimit: n(2000), MemoryRequest: n(512 << 20), MemoryLimit: n(2_000_000_000)}},
		Projects: map[string]map[model.SizeGroup]jobsize.Size{
			"sales": {model.SizeGroupCompile: {MemoryLimit: n(4 << 30)}, model.SizeGroupPythonApi: {}}},
	}, got)
}

// The maximums themselves are sizes a Job may have.
func TestTheWorkerReadsTheLargestJobSizes(t *testing.T) {
	got, missing := sizesOf(t, `{`+wholeDefault+`, "dbt": {"limits": {"cpu": 1000, "memory": "64Ti"}}}`, "")
	require.Empty(t, missing)
	assert.Equal(t, jobsize.Size{CPULimit: n(1000_000), MemoryLimit: n(64 << 40)}, got.Groups[model.SizeGroupDbt])
}

// A worker with neither setting gives its Jobs the built-in sizes, and one with
// project sizes alone lays those over them.
func TestAWorkerWithNoJobSizesUsesTheBuiltInOnes(t *testing.T) {
	got, missing := sizesOf(t, "", " ")
	require.Empty(t, missing)
	assert.Equal(t, jobsize.Defaults(), got)

	got, missing = sizesOf(t, "", `{"sales": {"dbt": {"limits": {"memory": "3Gi"}}}}`)
	require.Empty(t, missing)
	want := jobsize.Defaults()
	want.Projects = map[string]map[model.SizeGroup]jobsize.Size{"sales": {model.SizeGroupDbt: {MemoryLimit: n(3 << 30)}}}
	assert.Equal(t, want, got)
}

// A size the worker cannot read stops it at start, naming the setting, the
// size and the value: it never runs a Job with a size other than the one the
// admin wrote.
func TestJobSizesTheWorkerCannotReadStopItAtStart(t *testing.T) {
	for name, c := range map[string]struct{ groups, projects, want string }{
		"no JSON": {`dbt=1Gi`, ``,
			`WORKER_JOB_SIZES (not a JSON object of size groups to their sizes: invalid character 'd' looking for beginning of value)`},
		"a name that is no group": {`{` + wholeDefault + `, "dbt-run": {}}`, ``,
			`WORKER_JOB_SIZES ("dbt-run" is no size group (default, dbt, compile, python-node, python-csv, python-api, validation))`},
		"a project's name that is no group": {``, `{"sales": {"seed": {}}}`,
			`WORKER_PROJECT_JOB_SIZES (project sales: "seed" is no size group (dbt, compile, python-node, python-csv, python-api, validation))`},
		"a project's default": {``, `{"sales": {"default": {}}}`,
			`WORKER_PROJECT_JOB_SIZES (project sales: "default" is no size group (dbt, compile, python-node, python-csv, python-api, validation))`},
		"a project with no name": {``, `{"": {"dbt": {}}}`, `WORKER_PROJECT_JOB_SIZES (a project has no name)`},
		"an unknown part": {`{` + wholeDefault + `, "dbt": {"request": {"memory": "1Gi"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: "request" is neither requests nor limits)`},
		"an unknown resource": {`{` + wholeDefault + `, "dbt": {"limits": {"ram": "1Gi"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits: "ram" is neither cpu nor memory)`},
		"memory with no unit": {`{` + wholeDefault + `, "dbt": {"limits": {"memory": "512"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits.memory "512" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi)`},
		"memory in thousandths of a byte": {`{` + wholeDefault + `, "dbt": {"limits": {"memory": "512m"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits.memory "512m" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi)`},
		"more memory than any machine has": {``, `{"sales": {"dbt": {"limits": {"memory": "65Ti"}}}}`,
			`WORKER_PROJECT_JOB_SIZES (project sales: dbt: limits.memory "65Ti" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi)`},
		"a memory limit of zero": {`{` + wholeDefault + `, "dbt": {"limits": {"memory": "0"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits.memory is 0, which Kubernetes reads as no limit)`},
		"a CPU limit of zero": {`{` + wholeDefault + `, "dbt": {"limits": {"cpu": 0}}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits.cpu is 0, which Kubernetes reads as no limit)`},
		"CPU that is no number": {`{` + wholeDefault + `, "dbt": {"requests": {"cpu": "half"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: requests.cpu "half" is no number of cores or thousandths of one up to 1000 cores, such as 0.5 or 500m)`},
		"more CPU than any machine has": {`{` + wholeDefault + `, "dbt": {"requests": {"cpu": "1000001m"}}}`, ``,
			`WORKER_JOB_SIZES (dbt: requests.cpu "1000001m" is no number of cores or thousandths of one up to 1000 cores, such as 0.5 or 500m)`},
		"CPU finer than a thousandth": {`{` + wholeDefault + `, "dbt": {"requests": {"cpu": 0.0001}}}`, ``,
			`WORKER_JOB_SIZES (dbt: requests.cpu "0.0001" is no number of cores or thousandths of one up to 1000 cores, such as 0.5 or 500m)`},
		"null for the sizes": {`null`, ``, `WORKER_JOB_SIZES (not a JSON object of size groups to their sizes: null)`},
		"null for a size":    {`{` + wholeDefault + `, "dbt": null}`, ``, `WORKER_JOB_SIZES (dbt: null is no size)`},
		"null for a part of a size": {`{` + wholeDefault + `, "dbt": {"limits": null}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits is null, not an object of cpu and memory)`},
		"null for a value": {`{` + wholeDefault + `, "dbt": {"limits": {"memory": null}}}`, ``,
			`WORKER_JOB_SIZES (dbt: limits.memory "null" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi)`},
		"null for the projects": {``, `null`, `WORKER_PROJECT_JOB_SIZES (not a JSON object of projects to their sizes: null)`},
		"null for a project": {``, `{"sales": null}`,
			`WORKER_PROJECT_JOB_SIZES (project sales: not a JSON object of size groups to their sizes: null)`},
		"no default": {`{"dbt": {"limits": {"memory": "1Gi"}}}`, ``,
			`WORKER_JOB_SIZES, WORKER_PROJECT_JOB_SIZES (the default size sets no requests.cpu, which every Job needs)`},
		"a request over the limit of another setting": {`{` + wholeDefault + `}`, `{"sales": {"dbt": {"limits": {"memory": "128Mi"}}}}`,
			`WORKER_JOB_SIZES, WORKER_PROJECT_JOB_SIZES (the dbt size of project sales requests 256Mi of memory, over its limit of 128Mi)`},
	} {
		_, missing := sizesOf(t, c.groups, c.projects)
		assert.Equal(t, []string{c.want}, missing, name)
	}
}
