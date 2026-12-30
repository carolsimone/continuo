package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"k8s.io/apimachinery/pkg/api/resource"
)

// JobCPUPattern and JobMemoryPattern are how the settings of the Job sizes write
// a value, the patterns of the chart's worker.jobSizes and
// worker.projectJobSizes: CPU as a number of cores with at most three decimals
// or as thousandths of a core, memory as a whole number of a unit, or 0. Memory
// always names its unit, since a number alone would be bytes.
const (
	JobCPUPattern    = `^([0-9]{1,4}(\.[0-9]{1,3})?|[0-9]{1,7}m)$`
	JobMemoryPattern = `^(0|[0-9]{1,7}(Ki|Mi|Gi|Ti|k|M|G|T))$`
)

// MaxJobCPU, in thousandths of a core, and MaxJobMemory, in bytes, are the
// largest values a Job size may name: 1000 cores and 64 TiB.
const (
	MaxJobCPU    = int64(1000 * 1000)
	MaxJobMemory = int64(64) << 40
)

var (
	jobCPUPattern    = regexp.MustCompile(JobCPUPattern)
	jobMemoryPattern = regexp.MustCompile(JobMemoryPattern)
)

// defaultSize is the name, beside the size groups, under which
// WORKER_JOB_SIZES holds the size every group falls back to.
const defaultSize = "default"

// jobSizes reads how much CPU and memory the containers of the worker's Jobs
// request and may use. WORKER_JOB_SIZES is a JSON object from each size group,
// and default, to its size, {"requests": {"cpu", "memory"}, "limits": {"cpu",
// "memory"}}, every value optional; unset selects the built-in sizes
// (jobsize.Defaults). WORKER_PROJECT_JOB_SIZES is a JSON object from each
// project's name to such an object, with no default; unset names no project. The
// chart writes them from worker.jobSizes and worker.projectJobSizes. A value the
// worker cannot apply stops it at startup: no JSON object, null at any level, a name that is no
// size group, a project with no name, an unknown field, a value that matches no
// pattern (JobCPUPattern, JobMemoryPattern) or is over its maximum, a limit of
// zero, and sizes jobsize.Settings.Check refuses. Names are read in order, so one
// value always gives one error.
func jobSizes(v *pkgconfig.Validator) jobsize.Settings {
	settings, ok := jobsize.Defaults(), true
	if raw := strings.TrimSpace(os.Getenv("WORKER_JOB_SIZES")); raw != "" {
		groups, fallback, err := parseJobSizes([]byte(raw), true)
		if err != nil {
			v.Add(fmt.Sprintf("WORKER_JOB_SIZES (%v)", err))
			ok = false
		}
		settings.Default, settings.Groups = fallback, groups
	}
	if raw := strings.TrimSpace(os.Getenv("WORKER_PROJECT_JOB_SIZES")); raw != "" {
		projects, err := parseProjectJobSizes([]byte(raw))
		if err != nil {
			v.Add(fmt.Sprintf("WORKER_PROJECT_JOB_SIZES (%v)", err))
			ok = false
		}
		settings.Projects = projects
	}
	if ok {
		if err := settings.Check(); err != nil {
			v.Add(fmt.Sprintf("WORKER_JOB_SIZES, WORKER_PROJECT_JOB_SIZES (%v)", err))
		}
	}
	return settings
}

func parseProjectJobSizes(raw []byte) (map[string]map[model.SizeGroup]jobsize.Size, error) {
	var projects map[string]json.RawMessage
	if err := json.Unmarshal(raw, &projects); err != nil {
		return nil, fmt.Errorf("not a JSON object of projects to their sizes: %w", err)
	}
	if projects == nil {
		return nil, errors.New("not a JSON object of projects to their sizes: null")
	}
	var out map[string]map[model.SizeGroup]jobsize.Size
	for _, project := range slices.Sorted(maps.Keys(projects)) {
		if project == "" {
			return nil, errors.New("a project has no name")
		}
		groups, _, err := parseJobSizes(projects[project], false)
		if err != nil {
			return nil, fmt.Errorf("project %s: %w", project, err)
		}
		if out == nil {
			out = map[string]map[model.SizeGroup]jobsize.Size{}
		}
		out[project] = groups
	}
	return out, nil
}

// parseJobSizes reads a JSON object from size groups to their sizes, and, when
// withDefault, the default size beside them.
func parseJobSizes(raw []byte, withDefault bool) (map[model.SizeGroup]jobsize.Size, jobsize.Size, error) {
	var sizes map[string]map[string]map[string]json.RawMessage
	if err := json.Unmarshal(raw, &sizes); err != nil {
		return nil, jobsize.Size{}, fmt.Errorf("not a JSON object of size groups to their sizes: %w", err)
	}
	if sizes == nil {
		return nil, jobsize.Size{}, errors.New("not a JSON object of size groups to their sizes: null")
	}
	var fallback jobsize.Size
	groups := map[model.SizeGroup]jobsize.Size{}
	for _, name := range slices.Sorted(maps.Keys(sizes)) {
		isDefault := withDefault && name == defaultSize
		if !isDefault && !model.SizeGroup(name).IsValid() {
			return nil, jobsize.Size{}, fmt.Errorf("%q is no size group (%s)", name, sizeNames(withDefault))
		}
		size, err := parseJobSize(sizes[name])
		if err != nil {
			return nil, jobsize.Size{}, fmt.Errorf("%s: %w", name, err)
		}
		if isDefault {
			fallback = size
			continue
		}
		groups[model.SizeGroup(name)] = size
	}
	return groups, fallback, nil
}

// sizeNames lists the names a size may have, for an error.
func sizeNames(withDefault bool) string {
	var names []string
	if withDefault {
		names = append(names, defaultSize)
	}
	for _, g := range model.SizeGroups() {
		names = append(names, string(g))
	}
	return strings.Join(names, ", ")
}

func parseJobSize(parts map[string]map[string]json.RawMessage) (jobsize.Size, error) {
	var out jobsize.Size
	if parts == nil {
		return jobsize.Size{}, errors.New("null is no size")
	}
	for _, part := range slices.Sorted(maps.Keys(parts)) {
		cpu, memory := &out.CPURequest, &out.MemoryRequest
		switch part {
		case "requests":
		case "limits":
			cpu, memory = &out.CPULimit, &out.MemoryLimit
		default:
			return jobsize.Size{}, fmt.Errorf("%q is neither requests nor limits", part)
		}
		if parts[part] == nil {
			return jobsize.Size{}, fmt.Errorf("%s is null, not an object of cpu and memory", part)
		}
		for _, name := range slices.Sorted(maps.Keys(parts[part])) {
			var err error
			switch name {
			case "cpu":
				*cpu, err = jobCPU(parts[part][name])
			case "memory":
				*memory, err = jobMemory(parts[part][name])
			default:
				return jobsize.Size{}, fmt.Errorf("%s: %q is neither cpu nor memory", part, name)
			}
			if err != nil {
				return jobsize.Size{}, fmt.Errorf("%s.%s %w", part, name, err)
			}
		}
	}
	const zeroLimit = "limits.%s is 0, which Kubernetes reads as no limit"
	if out.CPULimit != nil && *out.CPULimit == 0 {
		return jobsize.Size{}, fmt.Errorf(zeroLimit, "cpu")
	}
	if out.MemoryLimit != nil && *out.MemoryLimit == 0 {
		return jobsize.Size{}, fmt.Errorf(zeroLimit, "memory")
	}
	return out, nil
}

// jobCPU reads a CPU value, a JSON string or number, in thousandths of a core.
func jobCPU(raw json.RawMessage) (*int64, error) {
	text := unquoted(raw)
	if jobCPUPattern.MatchString(text) {
		if q, err := resource.ParseQuantity(text); err == nil && q.MilliValue() <= MaxJobCPU {
			milli := q.MilliValue()
			return &milli, nil
		}
	}
	return nil, fmt.Errorf("%q is no number of cores or thousandths of one up to 1000 cores, such as 0.5 or 500m", text)
}

// jobMemory reads a memory value in bytes.
func jobMemory(raw json.RawMessage) (*int64, error) {
	text := unquoted(raw)
	if jobMemoryPattern.MatchString(text) {
		if q, err := resource.ParseQuantity(text); err == nil && q.CmpInt64(MaxJobMemory) <= 0 {
			bytes := q.Value()
			return &bytes, nil
		}
	}
	return nil, fmt.Errorf("%q is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi", text)
}

// unquoted is the text of a JSON string, or the JSON itself for any other value.
func unquoted(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil && string(raw) != "null" {
		return text
	}
	return string(raw)
}
