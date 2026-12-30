package recipe

import (
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// recipeJSON is the JSON form of a Recipe.
type recipeJSON struct {
	Version    uint32          `json:"version"`
	Job        jobJSON         `json:"job"`
	Scratch    []string        `json:"scratch,omitempty"`
	Containers []containerJSON `json:"containers"`
	Inputs     []fileJSON      `json:"inputs,omitempty"`
	Outputs    []fileJSON      `json:"outputs,omitempty"`
}

type fileJSON struct {
	ID        string     `json:"id"`
	Scratch   string     `json:"scratch"`
	Name      string     `json:"name"`
	Optional  bool       `json:"optional,omitempty"`
	CacheKey  string     `json:"cache_key,omitempty"`
	StampName *stampJSON `json:"stamp_name,omitempty"`
	Archive   bool       `json:"archive,omitempty"`
}

type stampJSON struct {
	Release string `json:"release,omitempty"`
	Path    string `json:"path"`
}

func fileToJSON(f File) fileJSON {
	out := fileJSON{ID: f.ID, Scratch: f.Scratch, Name: f.Name, Optional: f.Optional, CacheKey: f.CacheKey, Archive: f.Archive}
	if f.StampName != (StampName{}) {
		out.StampName = &stampJSON{Release: f.StampName.Release, Path: f.StampName.Path}
	}
	return out
}

func fileFromJSON(f fileJSON) File {
	out := File{ID: f.ID, Scratch: f.Scratch, Name: f.Name, Optional: f.Optional, CacheKey: f.CacheKey, Archive: f.Archive}
	if f.StampName != nil {
		out.StampName = StampName{Release: f.StampName.Release, Path: f.StampName.Path}
	}
	return out
}

type jobJSON struct {
	Name                  string            `json:"name"`
	Kind                  string            `json:"kind"`
	Labels                map[string]string `json:"labels,omitempty"`
	MachineTimeoutSeconds uint32            `json:"machine_timeout_seconds,omitempty"`
	StartTimeoutSeconds   uint32            `json:"start_timeout_seconds"`
	DeadlineSeconds       uint32            `json:"deadline_seconds"`
	StopOnStartError      bool              `json:"stop_on_start_error"`
	Fix                   bool              `json:"fix,omitempty"`
	Project               string            `json:"project,omitempty"`
	SizeGroup             string            `json:"size_group,omitempty"`
	AskedMemoryBytes      int64             `json:"asked_memory_bytes,omitempty"`
	AskedCPUMillicores    int64             `json:"asked_cpu_millicores,omitempty"`
	MemoryKills           int32             `json:"memory_kills,omitempty"`
}

type containerJSON struct {
	Name    string      `json:"name"`
	Init    bool        `json:"init,omitempty"`
	Image   string      `json:"image"`
	Command []string    `json:"command,omitempty"`
	Env     []envJSON   `json:"env,omitempty"`
	Roles   []roleJSON  `json:"roles,omitempty"`
	Mounts  []mountJSON `json:"mounts,omitempty"`
	Profile string      `json:"profile"`
}

type roleJSON struct {
	Name   string `json:"name"`
	Secret string `json:"secret,omitempty"`
}

type envJSON struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type mountJSON struct {
	Scratch  string `json:"scratch"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

// Encode returns the JSON form of r, indented for people to read.
func Encode(r Recipe) ([]byte, error) {
	out := recipeJSON{Version: r.Version, Scratch: r.Scratch, Job: jobJSON{
		Name: r.Job.Name, Kind: r.Job.Kind, Labels: r.Job.Labels,
		MachineTimeoutSeconds: r.Job.MachineTimeoutSeconds, StartTimeoutSeconds: r.Job.StartTimeoutSeconds, DeadlineSeconds: r.Job.DeadlineSeconds,
		StopOnStartError: r.Job.StopOnStartError, Fix: r.Job.Fix, Project: r.Job.Project, SizeGroup: string(r.Job.SizeGroup),
		AskedMemoryBytes: r.Job.Asked.MemoryBytes, AskedCPUMillicores: r.Job.Asked.CPUMillicores, MemoryKills: r.Job.MemoryKills,
	}}
	for _, c := range r.Containers {
		cj := containerJSON{Name: c.Name, Init: c.Init, Image: c.Image, Command: c.Command, Profile: string(c.Profile)}
		for _, e := range c.Env {
			cj.Env = append(cj.Env, envJSON(e))
		}
		for _, role := range c.Roles {
			cj.Roles = append(cj.Roles, roleJSON{Name: string(role.Name), Secret: role.Secret})
		}
		for _, m := range c.Mounts {
			cj.Mounts = append(cj.Mounts, mountJSON(m))
		}
		out.Containers = append(out.Containers, cj)
	}
	for _, f := range r.Inputs {
		out.Inputs = append(out.Inputs, fileToJSON(f))
	}
	for _, f := range r.Outputs {
		out.Outputs = append(out.Outputs, fileToJSON(f))
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode recipe %s: %w", r.Job.Name, err)
	}
	return raw, nil
}

// Decode reads a recipe from its JSON form.
func Decode(raw []byte) (Recipe, error) {
	var in recipeJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return Recipe{}, fmt.Errorf("decode recipe: %w", err)
	}
	r := Recipe{Version: in.Version, Scratch: in.Scratch, Job: Job{
		Name: in.Job.Name, Kind: in.Job.Kind, Labels: in.Job.Labels,
		MachineTimeoutSeconds: in.Job.MachineTimeoutSeconds, StartTimeoutSeconds: in.Job.StartTimeoutSeconds, DeadlineSeconds: in.Job.DeadlineSeconds,
		StopOnStartError: in.Job.StopOnStartError, Fix: in.Job.Fix, Project: in.Job.Project, SizeGroup: model.SizeGroup(in.Job.SizeGroup),
		Asked: model.JobAmounts{MemoryBytes: in.Job.AskedMemoryBytes, CPUMillicores: in.Job.AskedCPUMillicores}, MemoryKills: in.Job.MemoryKills,
	}}
	for _, cj := range in.Containers {
		c := Container{Name: cj.Name, Init: cj.Init, Image: cj.Image, Command: cj.Command, Profile: Profile(cj.Profile)}
		for _, e := range cj.Env {
			c.Env = append(c.Env, EnvVar(e))
		}
		for _, role := range cj.Roles {
			c.Roles = append(c.Roles, Role{Name: model.SecretRole(role.Name), Secret: role.Secret})
		}
		for _, m := range cj.Mounts {
			c.Mounts = append(c.Mounts, Mount(m))
		}
		r.Containers = append(r.Containers, c)
	}
	for _, f := range in.Inputs {
		r.Inputs = append(r.Inputs, fileFromJSON(f))
	}
	for _, f := range in.Outputs {
		r.Outputs = append(r.Outputs, fileFromJSON(f))
	}
	return r, nil
}
