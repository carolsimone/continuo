package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// The two parts of the maximum Job size: the most any project's node may ask
// for, and a project's own, by its name.
const (
	maxForEveryProject = "default"
	maxForOneProject   = "projects"
)

// ParseMaxJobSize reads the maximum Job size as the chart writes worker.maxJobSize
// into the worker's settings ConfigMap: a JSON object {"default": {"cpu",
// "memory"}, "projects": {"<project>": {"cpu", "memory"}}}, in the form of a Job
// size's values (JobCPUPattern, JobMemoryPattern). The default sets both values,
// a project either or both, and projects may be left out. It refuses anything
// else, null at any level and a value of 0, which would let no node ask for
// anything, included. Names are read in order, so one value always gives one
// error.
func ParseMaxJobSize(raw []byte) (model.MaxJobSizes, error) {
	var parts map[string]json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		return model.MaxJobSizes{}, fmt.Errorf("not a JSON object of default and projects: %w", err)
	}
	if parts == nil {
		return model.MaxJobSizes{}, errors.New("not a JSON object of default and projects: null")
	}
	var out model.MaxJobSizes
	for _, part := range slices.Sorted(maps.Keys(parts)) {
		var err error
		switch part {
		case maxForEveryProject:
			out.Default, err = parseJobAmounts(parts[part])
			if err != nil {
				err = fmt.Errorf("%s%w", part, err)
			}
		case maxForOneProject:
			out.Projects, err = parseProjectAmounts(parts[part])
		default:
			err = fmt.Errorf("%q is neither default nor projects", part)
		}
		if err != nil {
			return model.MaxJobSizes{}, err
		}
	}
	if out.Default.CPUMillicores == 0 {
		return model.MaxJobSizes{}, errors.New("default sets no cpu")
	}
	if out.Default.MemoryBytes == 0 {
		return model.MaxJobSizes{}, errors.New("default sets no memory")
	}
	return out, nil
}

func parseProjectAmounts(raw json.RawMessage) (map[string]model.JobAmounts, error) {
	var projects map[string]json.RawMessage
	if err := json.Unmarshal(raw, &projects); err != nil {
		return nil, fmt.Errorf("projects is not a JSON object of projects to their maximums: %w", err)
	}
	if projects == nil {
		return nil, errors.New("projects is not a JSON object of projects to their maximums: null")
	}
	var out map[string]model.JobAmounts
	for _, project := range slices.Sorted(maps.Keys(projects)) {
		if project == "" {
			return nil, errors.New("a project has no name")
		}
		amounts, err := parseJobAmounts(projects[project])
		if err != nil {
			return nil, fmt.Errorf("projects.%s%w", project, err)
		}
		if out == nil {
			out = map[string]model.JobAmounts{}
		}
		out[project] = amounts
	}
	return out, nil
}

// parseJobAmounts reads {"cpu", "memory"}, each optional; its errors go on from
// the name of what holds them.
func parseJobAmounts(raw json.RawMessage) (model.JobAmounts, error) {
	var values map[string]json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil || values == nil {
		return model.JobAmounts{}, errors.New(" is not a JSON object of cpu and memory")
	}
	var out model.JobAmounts
	for _, name := range slices.Sorted(maps.Keys(values)) {
		read, into := jobCPU, &out.CPUMillicores
		switch name {
		case "cpu":
		case "memory":
			read, into = jobMemory, &out.MemoryBytes
		default:
			return model.JobAmounts{}, fmt.Errorf(": %q is neither cpu nor memory", name)
		}
		amount, err := read(values[name])
		if err != nil {
			return model.JobAmounts{}, fmt.Errorf(".%s %w", name, err)
		}
		if *amount == 0 {
			return model.JobAmounts{}, fmt.Errorf(".%s is 0, so no node could ask for any", name)
		}
		*into = *amount
	}
	return out, nil
}
