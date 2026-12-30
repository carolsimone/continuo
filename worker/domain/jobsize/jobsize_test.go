package jobsize_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const mebibyte = int64(1) << 20

func n(v int64) *int64 { return &v }

// settings give every Job 250m and 256Mi, up to 1Gi; a compile 512Mi, up to
// 2Gi; and the compile of sales up to 4Gi.
func settings() jobsize.Settings {
	return jobsize.Settings{
		Default: jobsize.Size{CPURequest: n(250), MemoryRequest: n(256 * mebibyte), MemoryLimit: n(1024 * mebibyte)},
		Groups: map[model.SizeGroup]jobsize.Size{
			model.SizeGroupCompile: {MemoryRequest: n(512 * mebibyte), MemoryLimit: n(2048 * mebibyte)},
		},
		Projects: map[string]map[model.SizeGroup]jobsize.Size{
			"sales": {model.SizeGroupCompile: {MemoryLimit: n(4096 * mebibyte)}},
		},
	}
}

func job(kind, project string, group model.SizeGroup) recipe.Job {
	return recipe.Job{Kind: kind, Project: project, SizeGroup: group}
}

// Each value is looked up on its own: the project's size of the group first,
// then the group's, then the default's.
func TestEachValueComesFromTheProjectThenTheGroupThenTheDefault(t *testing.T) {
	for name, c := range map[string]struct {
		job  recipe.Job
		want jobsize.Size
	}{
		"a project's own compile limit, the group's request and the default's CPU": {
			job(recipe.KindCompile, "sales", model.SizeGroupCompile),
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(512 * mebibyte), MemoryLimit: n(4096 * mebibyte)}},
		"another project's compile": {
			job(recipe.KindCompile, "finance", model.SizeGroupCompile),
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(512 * mebibyte), MemoryLimit: n(2048 * mebibyte)}},
		"another group of the project": {
			job(recipe.KindTask, "sales", model.SizeGroupDbt),
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(256 * mebibyte), MemoryLimit: n(1024 * mebibyte)}},
		"a recipe that names no group": {
			job(recipe.KindCompile, "sales", ""),
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(256 * mebibyte), MemoryLimit: n(1024 * mebibyte)}},
		"a group the worker does not know": {
			job(recipe.KindTask, "sales", "python-gpu"),
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(256 * mebibyte), MemoryLimit: n(1024 * mebibyte)}},
	} {
		assert.Equal(t, c.want, settings().Of(c.job, "dbt-job"), name)
	}
}

// What the node asks for replaces the group's size field by field: memory is
// both what the container requests and the most it may use, CPU is only what it
// requests, and a value the node does not ask for stays the group's.
func TestWhatANodeAsksForReplacesItsGroupsSizeFieldByField(t *testing.T) {
	for name, c := range map[string]struct {
		asked model.JobAmounts
		want  jobsize.Size
	}{
		"memory": {model.JobAmounts{MemoryBytes: 8192 * mebibyte},
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(8192 * mebibyte), MemoryLimit: n(8192 * mebibyte)}},
		"less memory than the group's request": {model.JobAmounts{MemoryBytes: 64 * mebibyte},
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(64 * mebibyte), MemoryLimit: n(64 * mebibyte)}},
		"CPU": {model.JobAmounts{CPUMillicores: 2000},
			jobsize.Size{CPURequest: n(2000), MemoryRequest: n(256 * mebibyte), MemoryLimit: n(1024 * mebibyte)}},
		"both": {model.JobAmounts{MemoryBytes: 2048 * mebibyte, CPUMillicores: 500},
			jobsize.Size{CPURequest: n(500), MemoryRequest: n(2048 * mebibyte), MemoryLimit: n(2048 * mebibyte)}},
		"neither": {model.JobAmounts{},
			jobsize.Size{CPURequest: n(250), MemoryRequest: n(256 * mebibyte), MemoryLimit: n(1024 * mebibyte)}},
	} {
		j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
		j.Asked = c.asked
		assert.Equal(t, c.want, settings().Of(j, "dbt-job"), name)
	}
}

// Kubernetes refuses a container that requests more CPU than its limit, so a
// CPU limit an admin gave the group rises to what the node asks for, and a
// limit above it stays.
func TestACPULimitRisesToWhatTheNodeAsksFor(t *testing.T) {
	s := settings()
	s.Default.CPULimit = n(1000)
	j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
	j.Asked = model.JobAmounts{CPUMillicores: 2000}
	assert.Equal(t, n(2000), s.Of(j, "dbt-job").CPULimit)
	assert.Equal(t, n(2000), s.Of(j, "dbt-job").CPURequest)

	j.Asked = model.JobAmounts{CPUMillicores: 500}
	assert.Equal(t, n(1000), s.Of(j, "dbt-job").CPULimit)
	assert.Equal(t, n(500), s.Of(j, "dbt-job").CPURequest)
}

// A node's size is for its own container: continuo's steps keep their fixed
// size.
func TestWhatANodeAsksForLeavesContinuosOwnStepsAlone(t *testing.T) {
	want := jobsize.Size{CPURequest: n(10), MemoryRequest: n(32 * mebibyte), MemoryLimit: n(256 * mebibyte)}
	j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
	j.Asked = model.JobAmounts{MemoryBytes: 8192 * mebibyte, CPUMillicores: 2000}
	for _, step := range []string{recipe.MaskSetupContainer, recipe.StageInContainer, recipe.StageOutContainer} {
		assert.Equal(t, want, settings().Of(j, step), step)
	}
}

// The key of a Job whose node asks for memory says so, whatever CPU it asks
// for.
func TestTheKeyOfAJobSaysWhetherItsNodeAsksForMemory(t *testing.T) {
	j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
	assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt}, jobsize.KeyOf(j))
	j.Asked = model.JobAmounts{CPUMillicores: 2000}
	assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt}, jobsize.KeyOf(j))
	j.Asked = model.JobAmounts{MemoryBytes: 8192 * mebibyte}
	assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt, MemoryAsked: true}, jobsize.KeyOf(j))
}

// continuo's own steps have a fixed size, whatever the group's, so a large
// Job's size is not reserved for a step that copies a file.
func TestContinuosOwnStepsHaveAFixedSize(t *testing.T) {
	want := jobsize.Size{CPURequest: n(10), MemoryRequest: n(32 * mebibyte), MemoryLimit: n(256 * mebibyte)}
	for _, step := range []string{recipe.MaskSetupContainer, recipe.StageInContainer, recipe.StageOutContainer} {
		assert.Equal(t, want, settings().Of(job(recipe.KindCompile, "sales", model.SizeGroupCompile), step), step)
	}
}

// Kubernetes refuses, in a namespace whose quota names limits.cpu, a pod with
// one container that has no CPU limit, so a step takes the CPU limit an admin
// gave the Job's group, and never requests more than it.
func TestAStepTakesTheCPULimitOfItsJob(t *testing.T) {
	s := settings()
	s.Default.CPULimit = n(2000)
	step := s.Of(job(recipe.KindTask, "sales", model.SizeGroupDbt), recipe.StageInContainer)
	assert.Equal(t, n(2000), step.CPULimit)
	assert.Equal(t, n(10), step.CPURequest)

	s.Default.CPULimit = n(5)
	step = s.Of(job(recipe.KindTask, "sales", model.SizeGroupDbt), recipe.StageInContainer)
	assert.Equal(t, n(5), step.CPULimit)
	assert.Equal(t, n(5), step.CPURequest)
}

// A dependents drop must start within 20 seconds of its Job's creation, so
// each of its containers asks for no room and keeps its memory limit.
func TestADependentsDropAsksForNoRoom(t *testing.T) {
	drop := job(recipe.KindDependentsDrop, "sales", model.SizeGroupValidation)
	assert.Equal(t, jobsize.Size{CPURequest: n(0), MemoryRequest: n(0), MemoryLimit: n(1024 * mebibyte)}, settings().Of(drop, "drop-dependents"))
	assert.Equal(t, jobsize.Size{CPURequest: n(0), MemoryRequest: n(0), MemoryLimit: n(256 * mebibyte)}, settings().Of(drop, recipe.MaskSetupContainer))
}

// Settings with no reserved room give every Job requests of zero, its fixed
// steps too, and keep the limits, for the worker's check Jobs, which must start
// on a full cluster.
func TestUnreservedSettingsAskForNoRoom(t *testing.T) {
	check := job("images", "", model.SizeGroupValidation)
	unreserved := settings().Unreserved()
	assert.Equal(t, jobsize.Size{CPURequest: n(0), MemoryRequest: n(0), MemoryLimit: n(1024 * mebibyte)}, unreserved.Of(check, "validation"))
	assert.Equal(t, jobsize.Size{CPURequest: n(0), MemoryRequest: n(0), MemoryLimit: n(256 * mebibyte)}, unreserved.Of(check, recipe.MaskSetupContainer))
}

// The settings must give every Job a CPU request, a memory request and a
// memory limit, and no request over its limit once every value is looked up:
// the error names the setting, the size and the values.
func TestSettingsWithNoWholeDefaultOrARequestOverItsLimitAreRefused(t *testing.T) {
	require.NoError(t, settings().Check())
	require.NoError(t, jobsize.Defaults().Check())
	for name, c := range map[string]struct {
		change func(*jobsize.Settings)
		want   string
	}{
		"no default CPU request": {func(s *jobsize.Settings) { s.Default.CPURequest = nil },
			"the default size sets no requests.cpu, which every Job needs"},
		"no default memory request": {func(s *jobsize.Settings) { s.Default.MemoryRequest = nil },
			"the default size sets no requests.memory, which every Job needs"},
		"no default memory limit": {func(s *jobsize.Settings) { s.Default.MemoryLimit = nil },
			"the default size sets no limits.memory, which every Job needs"},
		"the default's own memory": {func(s *jobsize.Settings) { s.Default.MemoryRequest = n(2048 * mebibyte) },
			"the default size requests 2Gi of memory, over its limit of 1Gi"},
		"a group's limit under the default's request": {func(s *jobsize.Settings) {
			s.Groups[model.SizeGroupDbt] = jobsize.Size{MemoryLimit: n(128 * mebibyte)}
		}, "the dbt size requests 256Mi of memory, over its limit of 128Mi"},
		"a project's limit under the group's request": {func(s *jobsize.Settings) {
			s.Projects["sales"][model.SizeGroupCompile] = jobsize.Size{MemoryLimit: n(400 * mebibyte)}
		}, "the compile size of project sales requests 512Mi of memory, over its limit of 400Mi"},
		"CPU": {func(s *jobsize.Settings) {
			s.Projects["sales"][model.SizeGroupDbt] = jobsize.Size{CPURequest: n(1500), CPULimit: n(1000)}
		}, "the dbt size of project sales requests 1500m of CPU, over its limit of 1"},
	} {
		s := settings()
		c.change(&s)
		require.EqualError(t, s.Check(), c.want, name)
	}
}

// The text of a container killed for its memory names the Job by its size
// group, the project, the limit and what raises it: the admin's setting, or the
// node's own memory when the node asks for it. One of continuo's own steps,
// whose limit nothing raises, is named as that.
func TestTheTextOfAMemoryKillNamesTheJobItsLimitAndTheSetting(t *testing.T) {
	compile := jobsize.Key{Project: "sales", Group: model.SizeGroupCompile}
	for name, c := range map[string]struct {
		key              jobsize.Key
		container, limit string
		want             string
	}{
		"a compile": {compile, "compile", "2Gi",
			"the compile Job of project sales was killed at its memory limit of 2Gi; an admin can raise it (worker.projectJobSizes)"},
		"a recipe that names no group": {jobsize.Key{Project: "sales"}, "dbt-job", "1Gi",
			"the Job of project sales was killed at its memory limit of 1Gi; an admin can raise it (worker.jobSizes)"},
		"a group the worker does not know": {jobsize.Key{Project: "sales", Group: "python-gpu"}, "python-job", "1Gi",
			"the Job of project sales was killed at its memory limit of 1Gi; an admin can raise it (worker.jobSizes)"},
		"no project": {jobsize.Key{Group: model.SizeGroupValidation}, "validation", "1Gi",
			"the validation Job was killed at its memory limit of 1Gi; an admin can raise it (worker.jobSizes)"},
		"a node that asks for its memory": {jobsize.Key{Project: "ml", Group: model.SizeGroupPythonNode, MemoryAsked: true}, "python-job", "8Gi",
			"the python-node Job of project ml was killed at its memory limit of 8Gi, which its node asks for; the team can ask for more (the node's memory)"},
		"one of continuo's own steps": {compile, recipe.StageInContainer, "256Mi",
			"the stage-in step of the compile Job of project sales was killed at its memory limit of 256Mi, which is fixed"},
		"a container with no limit": {compile, "compile", "", ""},
	} {
		assert.Equal(t, c.want, c.key.KilledText(c.container, c.limit), name)
	}
}
