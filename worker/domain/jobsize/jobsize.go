// Package jobsize holds how much CPU and memory each container of the worker's
// Jobs requests and how much it may use. A recipe names a size group
// (recipe.Job.SizeGroup), and the worker looks the numbers up in its settings
// (WORKER_JOB_SIZES and WORKER_PROJECT_JOB_SIZES) by the group and the recipe's
// project. The only numbers a recipe holds are those the team's node asks for
// itself (recipe.Job.Asked), which replace the settings' field by field. A task's
// attempt that follows memory kills gets twice the memory for each, up to its
// project's maximum Job size (Settings.UpTo).
package jobsize

import (
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Size is what one container requests, the room Kubernetes keeps free for it on
// a machine, and what it may use at most: CPU in thousandths of a core, memory
// in bytes. A nil value is not set.
type Size struct {
	CPURequest, CPULimit       *int64
	MemoryRequest, MemoryLimit *int64
}

// over is s with each value it does not set taken from under.
func (s Size) over(under Size) Size {
	return Size{CPURequest: first(s.CPURequest, under.CPURequest), CPULimit: first(s.CPULimit, under.CPULimit),
		MemoryRequest: first(s.MemoryRequest, under.MemoryRequest), MemoryLimit: first(s.MemoryLimit, under.MemoryLimit)}
}

// asking is s for a node that asks for the amounts a: its memory is both what
// the container requests and the most it may use, its CPU only what the
// container requests. A CPU limit under the CPU asked for rises to it, because
// Kubernetes refuses a container that requests more than its limit.
func (s Size) asking(a model.JobAmounts) Size {
	if a.MemoryBytes > 0 {
		s.MemoryRequest, s.MemoryLimit = &a.MemoryBytes, &a.MemoryBytes
	}
	if a.CPUMillicores > 0 {
		s.CPURequest = &a.CPUMillicores
		if s.CPULimit != nil && *s.CPULimit < a.CPUMillicores {
			s.CPULimit = &a.CPUMillicores
		}
	}
	return s
}

// raised is s for an attempt that follows kills memory kills: its memory request
// and its memory limit doubled once for each, up to most, 0 for no maximum. The
// CPU stays, because Kubernetes kills no container for it.
func (s Size) raised(kills int32, most int64) Size {
	s.MemoryRequest, s.MemoryLimit = doubled(s.MemoryRequest, kills, most), doubled(s.MemoryLimit, kills, most)
	return s
}

// doubled is bytes doubled times times, up to most, 0 for no maximum; bytes at or
// above most stay as they are, so it is never less than bytes.
func doubled(bytes *int64, times int32, most int64) *int64 {
	if bytes == nil {
		return nil
	}
	if most == 0 {
		most = math.MaxInt64
	}
	out := *bytes
	for ; times > 0 && out > 0 && out < most; times-- {
		if out > most/2 {
			out = most
		} else {
			out *= 2
		}
	}
	return &out
}

func first(a, b *int64) *int64 {
	if a != nil {
		return a
	}
	return b
}

// Settings are the worker's Job sizes: Default for every Job, Groups for each
// size group and Projects for a group of one project, by the project's name.
type Settings struct {
	Default  Size
	Groups   map[model.SizeGroup]Size
	Projects map[string]map[model.SizeGroup]Size
	// mostMemory is how far memory kills may raise a Job's memory (UpTo); 0 sets
	// no maximum.
	mostMemory int64
	// unreserved makes every request zero (Unreserved).
	unreserved bool
}

const mebibyte = int64(1) << 20

// Defaults are the sizes of a worker whose settings name none, the defaults of
// the chart's worker.jobSizes. No container has a CPU limit.
func Defaults() Settings {
	size := func(requestMi, limitMi int64) Size {
		cpu, request, limit := int64(250), requestMi*mebibyte, limitMi*mebibyte
		return Size{CPURequest: &cpu, MemoryRequest: &request, MemoryLimit: &limit}
	}
	return Settings{Default: size(256, 1024), Groups: map[model.SizeGroup]Size{
		model.SizeGroupDbt: size(256, 1024), model.SizeGroupCompile: size(512, 2048),
		model.SizeGroupPythonNode: size(256, 2048), model.SizeGroupPythonCsv: size(256, 2048), model.SizeGroupPythonApi: size(256, 2048),
		model.SizeGroupValidation: size(128, 1024),
	}}
}

// DefaultMax is the maximum Job size of a worker whose settings name none, the
// default of the chart's worker.maxJobSize.
func DefaultMax() model.MaxJobSizes {
	return model.MaxJobSizes{Default: model.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8192 * mebibyte}}
}

// steps are continuo's own steps in a Job's pod: each copies files, so its size
// is fixed and a large Job's size is not reserved for it.
var steps = []string{recipe.MaskSetupContainer, recipe.StageInContainer, recipe.StageOutContainer}

// The fixed size of a step.
const (
	stepCPURequest    = int64(10)
	stepMemoryRequest = 32 * mebibyte
	stepMemoryLimit   = 256 * mebibyte
)

// Of is the size of the container of the name in the Job j: the one its key
// looks up, with what j's node asks for in place of it (asking), raised for the
// memory kills before it (raised). One of
// continuo's own steps has a fixed size and the CPU limit of its Job, because a
// namespace whose ResourceQuota names limits.cpu admits no pod with a container
// that has none. A dependents drop, whose pod must start within 20 seconds of
// its Job's creation, and every Job of Unreserved settings request nothing, so
// they never wait for room on a full cluster.
func (s Settings) Of(j recipe.Job, container string) Size {
	out := s.own(j).raised(j.MemoryKills, s.mostMemory)
	if slices.Contains(steps, container) {
		cpu, request, limit := stepCPURequest, stepMemoryRequest, stepMemoryLimit
		if out.CPULimit != nil {
			cpu = min(cpu, *out.CPULimit)
		}
		out = Size{CPURequest: &cpu, CPULimit: out.CPULimit, MemoryRequest: &request, MemoryLimit: &limit}
	}
	if s.unreserved || j.Kind == recipe.KindDependentsDrop {
		var cpu, memory int64
		out.CPURequest, out.MemoryRequest = &cpu, &memory
	}
	return out
}

// own is the size of the containers of the Job j that are not continuo's steps
// before any memory kill: the one its key looks up, with what its node asks for.
func (s Settings) own(j recipe.Job) Size { return s.lookup(recipeKey(j)).asking(j.Asked) }

// UpTo is s for the Jobs of a project whose maximum Job size is most: memory
// kills raise a Job's memory no further.
func (s Settings) UpTo(most model.JobAmounts) Settings {
	s.mostMemory = most.MemoryBytes
	return s
}

// Unreserved is s for Jobs that ask for no room: every request is zero, and
// every limit stays.
func (s Settings) Unreserved() Settings {
	s.unreserved = true
	return s
}

// lookup is the size k names. Each value comes from the size of the group in
// the project, else the group's, else the default's; a key with no group, or one
// the settings do not hold, has the default size.
func (s Settings) lookup(k Key) Size {
	return s.Projects[k.Project][k.Group].over(s.Groups[k.Group]).over(s.Default)
}

// Check refuses settings that leave a Job without a CPU request, a memory
// request or a memory limit, which the default size must set, and a size whose
// request is over its limit once every value is looked up. Sizes are read in the
// order of the vocabulary and projects by name, so one value always gives one
// error.
func (s Settings) Check() error {
	for _, v := range []struct {
		field string
		value *int64
	}{{"requests.cpu", s.Default.CPURequest}, {"requests.memory", s.Default.MemoryRequest}, {"limits.memory", s.Default.MemoryLimit}} {
		if v.value == nil {
			return fmt.Errorf("the default size sets no %s, which every Job needs", v.field)
		}
	}
	if err := s.Default.check("the default size"); err != nil {
		return err
	}
	for _, group := range model.SizeGroups() {
		if err := s.lookup(Key{Group: group}).check(fmt.Sprintf("the %s size", group)); err != nil {
			return err
		}
	}
	for _, project := range slices.Sorted(maps.Keys(s.Projects)) {
		for _, group := range model.SizeGroups() {
			if err := s.lookup(Key{Project: project, Group: group}).check(fmt.Sprintf("the %s size of project %s", group, project)); err != nil {
				return err
			}
		}
	}
	return nil
}

// check refuses a request over its limit, naming the size as named.
func (s Size) check(named string) error {
	if s.CPURequest != nil && s.CPULimit != nil && *s.CPURequest > *s.CPULimit {
		return fmt.Errorf("%s requests %s of CPU, over its limit of %s", named, model.CPUText(*s.CPURequest), model.CPUText(*s.CPULimit))
	}
	if s.MemoryRequest != nil && s.MemoryLimit != nil && *s.MemoryRequest > *s.MemoryLimit {
		return fmt.Errorf("%s requests %s of memory, over its limit of %s", named, model.MemoryText(*s.MemoryRequest), model.MemoryText(*s.MemoryLimit))
	}
	return nil
}

// Key is where the size of a Job's containers comes from: the project and the
// size group its recipe names, by which it is looked up, and whether the Job's
// node asks for its memory itself.
type Key struct {
	Project     string
	Group       model.SizeGroup
	MemoryAsked bool
	// MemoryRaised is true when the memory limit was raised for the memory kills
	// before the attempt.
	MemoryRaised bool
	// AtMaximum is true for a task's Job whose memory limit is its project's
	// maximum Job size or above it, so no attempt of the task gets more. No other
	// Job is: none is run again with more memory.
	AtMaximum bool
}

// recipeKey is the part of the Job j's key its recipe alone gives.
func recipeKey(j recipe.Job) Key {
	return Key{Project: j.Project, Group: j.SizeGroup, MemoryAsked: j.Asked.MemoryBytes > 0}
}

// KeyOf is where the sizes of the Job j come from.
func (s Settings) KeyOf(j recipe.Job) Key {
	k := recipeKey(j)
	own := s.own(j)
	if limit := own.raised(j.MemoryKills, s.mostMemory).MemoryLimit; limit != nil {
		k.MemoryRaised = *limit > *own.MemoryLimit
		k.AtMaximum = j.Kind == recipe.KindTask && s.mostMemory > 0 && *limit >= s.mostMemory
	}
	return k
}

// KilledEnding is how an attempt ended whose container of the name was killed at
// its memory limit: a word of its own for one of continuo's own steps, whose limit
// is fixed and says nothing of the Job's size, and for a Job that is AtMaximum, so
// that no later attempt of its task gets more memory.
func (k Key) KilledEnding(container string) model.WorkerEnding {
	switch {
	case slices.Contains(steps, container):
		return model.WorkerEndingStepOutOfMemory
	case k.AtMaximum:
		return model.WorkerEndingOutOfMemoryAtMaximum
	}
	return model.WorkerEndingOutOfMemory
}

// KilledText says that the container of the name was killed at its memory
// limit, limit as Kubernetes writes it, in one sentence for people: the Job by
// its size group and its project, the limit, and what raises it: the maximum Job
// size, worker.maxJobSize, which an admin sets, for a Job that can get no more
// under it (AtMaximum); the node's own memory when continuo raised the
// limit after an earlier memory kill or the node asks for its memory; otherwise
// the chart setting an admin raises it with, a group of a project in
// worker.projectJobSizes, any other size in worker.jobSizes. Nothing raises the limit of one of continuo's own steps, so
// its sentence names the step alone. It is empty for a container with no limit.
func (k Key) KilledText(container, limit string) string {
	if limit == "" {
		return ""
	}
	job, setting := "Job", "worker.jobSizes"
	if k.Group.IsValid() {
		job = string(k.Group) + " Job"
		if k.Project != "" {
			setting = "worker.projectJobSizes"
		}
	}
	if k.Project != "" {
		job += " of project " + k.Project
	}
	if slices.Contains(steps, container) {
		return fmt.Sprintf("the %s step of the %s was killed at its memory limit of %s, which is fixed", container, job, limit)
	}
	if k.AtMaximum {
		return fmt.Sprintf("the %s was killed at its memory limit of %s, the most it can get; an admin can raise the maximum for the project (worker.maxJobSize)", job, limit)
	}
	if k.MemoryRaised {
		return fmt.Sprintf("the %s was killed at its memory limit of %s, which continuo raised after an earlier memory kill; the team can ask for more (the node's memory)", job, limit)
	}
	if k.MemoryAsked {
		return fmt.Sprintf("the %s was killed at its memory limit of %s, which its node asks for; the team can ask for more (the node's memory)", job, limit)
	}
	return fmt.Sprintf("the %s was killed at its memory limit of %s; an admin can raise it (%s)", job, limit, setting)
}
