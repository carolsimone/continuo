// Package recipepb maps a recipe (pkg/recipe) to and from its message on the
// worker connection (worker.v1.Recipe). execution-controller encodes the
// recipe of each Run intent with ToProto and the worker decodes it with
// FromProto, so the two ends read one mapping: a field one maps and the other
// forgets cannot exist. recipepb_test.go fills every field of recipe.Recipe by
// reflection and sends the recipe over the wire, so a field added to the
// recipe, or to a type it holds, without a place in this mapping fails it, and
// it holds each direction on its own to a recipe and a message written by
// hand, so a mistake made in both directions at once (two fields swapped) does
// not cancel out across a round trip.
package recipepb

import (
	"github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// ToProto is r as the Run intent carries it. A file is carried by its id,
// scratch folder, name, whether it is optional, its cache key, its stamp name
// and whether it is an archive, never by where it is stored.
func ToProto(r recipe.Recipe) *workerv1.Recipe {
	out := &workerv1.Recipe{Version: r.Version, Scratch: r.Scratch, Job: &workerv1.RecipeJob{
		Name: r.Job.Name, Kind: r.Job.Kind, Labels: r.Job.Labels, MachineTimeoutSeconds: r.Job.MachineTimeoutSeconds,
		StartTimeoutSeconds: r.Job.StartTimeoutSeconds, DeadlineSeconds: r.Job.DeadlineSeconds, StopOnStartError: r.Job.StopOnStartError, Fix: r.Job.Fix,
		Project: r.Job.Project, SizeGroup: string(r.Job.SizeGroup),
		AskedMemoryBytes: r.Job.Asked.MemoryBytes, AskedCpuMillicores: r.Job.Asked.CPUMillicores, MemoryKills: r.Job.MemoryKills,
	}}
	for _, c := range r.Containers {
		pc := &workerv1.RecipeContainer{Name: c.Name, Init: c.Init, Image: c.Image, Command: c.Command,
			Profile: string(c.Profile)}
		for _, e := range c.Env {
			pc.Env = append(pc.Env, &workerv1.EnvVar{Name: e.Name, Value: e.Value})
		}
		for _, role := range c.Roles {
			pc.Roles = append(pc.Roles, &workerv1.RecipeRole{Name: string(role.Name), Secret: role.Secret})
		}
		for _, m := range c.Mounts {
			pc.Mounts = append(pc.Mounts, &workerv1.Mount{Scratch: m.Scratch, Path: m.Path, ReadOnly: m.ReadOnly})
		}
		out.Containers = append(out.Containers, pc)
	}
	for _, f := range r.Inputs {
		out.Inputs = append(out.Inputs, fileToProto(f))
	}
	for _, f := range r.Outputs {
		out.Outputs = append(out.Outputs, fileToProto(f))
	}
	return out
}

// FromProto is the recipe a Run intent carries; a missing message reads as a
// recipe with nothing set.
func FromProto(r *workerv1.Recipe) recipe.Recipe {
	j := r.GetJob()
	out := recipe.Recipe{Version: r.GetVersion(), Scratch: r.GetScratch(), Job: recipe.Job{
		Name: j.GetName(), Kind: j.GetKind(), Labels: j.GetLabels(), MachineTimeoutSeconds: j.GetMachineTimeoutSeconds(),
		StartTimeoutSeconds: j.GetStartTimeoutSeconds(), DeadlineSeconds: j.GetDeadlineSeconds(), StopOnStartError: j.GetStopOnStartError(), Fix: j.GetFix(),
		Project: j.GetProject(), SizeGroup: model.SizeGroup(j.GetSizeGroup()),
		Asked: model.JobAmounts{MemoryBytes: j.GetAskedMemoryBytes(), CPUMillicores: j.GetAskedCpuMillicores()}, MemoryKills: j.GetMemoryKills(),
	}}
	for _, c := range r.GetContainers() {
		rc := recipe.Container{Name: c.GetName(), Init: c.GetInit(), Image: c.GetImage(), Command: c.GetCommand(),
			Profile: recipe.Profile(c.GetProfile())}
		for _, e := range c.GetEnv() {
			rc.Env = append(rc.Env, recipe.EnvVar{Name: e.GetName(), Value: e.GetValue()})
		}
		for _, role := range c.GetRoles() {
			rc.Roles = append(rc.Roles, recipe.Role{Name: model.SecretRole(role.GetName()), Secret: role.GetSecret()})
		}
		for _, m := range c.GetMounts() {
			rc.Mounts = append(rc.Mounts, recipe.Mount{Scratch: m.GetScratch(), Path: m.GetPath(), ReadOnly: m.GetReadOnly()})
		}
		out.Containers = append(out.Containers, rc)
	}
	for _, f := range r.GetInputs() {
		out.Inputs = append(out.Inputs, fileFromProto(f))
	}
	for _, f := range r.GetOutputs() {
		out.Outputs = append(out.Outputs, fileFromProto(f))
	}
	return out
}

func fileToProto(f recipe.File) *workerv1.RecipeFile {
	return &workerv1.RecipeFile{Id: f.ID, Scratch: f.Scratch, Name: f.Name, Optional: f.Optional, CacheKey: f.CacheKey,
		StampRelease: f.StampName.Release, StampPath: f.StampName.Path, Archive: f.Archive}
}

func fileFromProto(f *workerv1.RecipeFile) recipe.File {
	return recipe.File{ID: f.GetId(), Scratch: f.GetScratch(), Name: f.GetName(), Optional: f.GetOptional(), CacheKey: f.GetCacheKey(),
		StampName: recipe.StampName{Release: f.GetStampRelease(), Path: f.GetStampPath()}, Archive: f.GetArchive()}
}
