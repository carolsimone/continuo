package jobsize_test

import (
	"math"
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

// upTo gives a project the maximum Job size of the memory, in MiB.
func upTo(mebibytes int64) model.JobAmounts {
	return model.JobAmounts{MemoryBytes: mebibytes * mebibyte}
}

// An attempt that follows memory kills gets twice the memory for each, both
// what it requests and the most it may use, up to its project's maximum and
// never less than its own size. Its CPU stays.
func TestEachMemoryKillBeforeAnAttemptDoublesItsMemory(t *testing.T) {
	for name, c := range map[string]struct {
		kills          int32
		asked          int64
		most           model.JobAmounts
		request, limit int64
	}{
		"none":                                {0, 0, upTo(8192), 256, 1024},
		"one":                                 {1, 0, upTo(8192), 512, 2048},
		"two":                                 {2, 0, upTo(8192), 1024, 4096},
		"up to the maximum":                   {2, 0, upTo(3072), 1024, 3072},
		"a size at the maximum":               {1, 0, upTo(1024), 512, 1024},
		"a size above the maximum":            {1, 0, upTo(512), 512, 1024},
		"a request above the maximum":         {1, 0, upTo(128), 256, 1024},
		"a node that asks for its memory":     {1, 3072, upTo(8192), 6144, 6144},
		"what a node asks for, twice doubled": {2, 3072, upTo(8192), 8192, 8192},
		"a project with no maximum":           {3, 0, model.JobAmounts{CPUMillicores: 4000}, 2048, 8192},
		"a number no task reaches":            {1000, 0, upTo(8192), 8192, 8192},
		"a number below 0":                    {-1, 0, upTo(8192), 256, 1024},
	} {
		j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
		j.MemoryKills, j.Asked.MemoryBytes = c.kills, c.asked*mebibyte
		assert.Equal(t, jobsize.Size{CPURequest: n(250), MemoryRequest: n(c.request * mebibyte), MemoryLimit: n(c.limit * mebibyte)},
			settings().UpTo(c.most).Of(j, "dbt-job"), name)
	}
}

// However often a size is doubled with no maximum over it, it stays a number of
// bytes.
func TestDoublingASizeNeverOverflows(t *testing.T) {
	j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
	j.MemoryKills = 1000
	got := settings().Of(j, "dbt-job")
	assert.Equal(t, n(math.MaxInt64), got.MemoryLimit)
	assert.Equal(t, n(math.MaxInt64), got.MemoryRequest)
}

// A memory kill doubles the task's own containers alone: continuo's steps keep
// their fixed size.
func TestAMemoryKillLeavesContinuosOwnStepsAlone(t *testing.T) {
	want := jobsize.Size{CPURequest: n(10), MemoryRequest: n(32 * mebibyte), MemoryLimit: n(256 * mebibyte)}
	j := job(recipe.KindTask, "sales", model.SizeGroupDbt)
	j.MemoryKills = 1
	for _, step := range []string{recipe.MaskSetupContainer, recipe.StageInContainer, recipe.StageOutContainer} {
		assert.Equal(t, want, settings().UpTo(upTo(8192)).Of(j, step), step)
	}
}

// The key of a task's Job says whether its memory was raised after a memory
// kill, and whether no attempt of the task can get more: its limit is its
// project's maximum, or above it. No other Job is ever at the maximum, because
// it is not run again with more memory.
func TestTheKeyOfAJobSaysWhetherItsMemoryWasRaisedAndCanBeRaisedAgain(t *testing.T) {
	for name, c := range map[string]struct {
		kind       string
		kills      int32
		most       model.JobAmounts
		raised, at bool
	}{
		"a first attempt":                       {recipe.KindTask, 0, upTo(8192), false, false},
		"after a memory kill":                   {recipe.KindTask, 1, upTo(8192), true, false},
		"raised to the maximum":                 {recipe.KindTask, 1, upTo(2048), true, true},
		"raised less than twice":                {recipe.KindTask, 1, upTo(1536), true, true},
		"a first attempt at the maximum":        {recipe.KindTask, 0, upTo(1024), false, true},
		"a size above the maximum":              {recipe.KindTask, 1, upTo(512), false, true},
		"a project with no maximum":             {recipe.KindTask, 1, model.JobAmounts{}, true, false},
		"a release check's Job, at the maximum": {recipe.KindValidation, 0, upTo(1024), false, false},
	} {
		j := job(c.kind, "sales", model.SizeGroupDbt)
		j.MemoryKills = c.kills
		assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt, MemoryRaised: c.raised, AtMaximum: c.at},
			settings().UpTo(c.most).KeyOf(j), name)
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
	assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt}, settings().KeyOf(j))
	j.Asked = model.JobAmounts{CPUMillicores: 2000}
	assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt}, settings().KeyOf(j))
	j.Asked = model.JobAmounts{MemoryBytes: 8192 * mebibyte}
	assert.Equal(t, jobsize.Key{Project: "sales", Group: model.SizeGroupDbt, MemoryAsked: true}, settings().KeyOf(j))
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
		"memory raised after a kill": {jobsize.Key{Project: "ml", Group: model.SizeGroupPythonNode, MemoryAsked: true, MemoryRaised: true}, "python-job", "4Gi",
			"the python-node Job of project ml was killed at its memory limit of 4Gi, which continuo raised after an earlier memory kill; the team can ask for more (the node's memory)"},
		"at the project's maximum": {jobsize.Key{Project: "ml", Group: model.SizeGroupPythonNode, MemoryRaised: true, AtMaximum: true}, "python-job", "8Gi",
			"the python-node Job of project ml was killed at its memory limit of 8Gi, the most it can get; an admin can raise the maximum for the project (worker.maxJobSize)"},
		"one of continuo's own steps, at the project's maximum": {jobsize.Key{Project: "sales", Group: model.SizeGroupCompile, AtMaximum: true}, recipe.StageInContainer, "256Mi",
			"the stage-in step of the compile Job of project sales was killed at its memory limit of 256Mi, which is fixed"},
		"one of continuo's own steps": {compile, recipe.StageInContainer, "256Mi",
			"the stage-in step of the compile Job of project sales was killed at its memory limit of 256Mi, which is fixed"},
		"a container with no limit": {compile, "compile", "", ""},
	} {
		assert.Equal(t, c.want, c.key.KilledText(c.container, c.limit), name)
	}
}
