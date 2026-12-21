package rules

import (
	"fmt"
	"path"
	"slices"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/imageref"
	"github.com/carolsimone/continuo/worker/domain/policy"
)

// Policy returns the refusal of r, and true, when a container that carries a
// secret role breaks the customer's policy file f: policy_refused, naming
// the first such container, in the order of r's containers, and the first
// of its roles the file does not allow it. The worker checks the command the
// container runs once its wrappers are read (policy.Command): mask and
// continuo-dbt are wrappers where the worker's own copy step installs them
// (installed). A
// container with a role that runs no command the file can check, its image's
// own command or a wrapper with no command after its separator, is refused.
// A container with no role is not checked.
func (rs Rules) Policy(r recipe.Recipe, f policy.File) (Refusal, bool) {
	refused := func(format string, args ...any) (Refusal, bool) {
		return Refusal{Rule: pkgmodel.WorkerRefusalPolicyRefused, Text: fmt.Sprintf(format, args...)}, true
	}
	for _, c := range r.Containers {
		if len(c.Roles) == 0 {
			continue
		}
		repo := repository(c.Image)
		command, ok := policy.Command(c.Command, rs.installed(r, c))
		for _, role := range c.Roles {
			if !ok {
				return refused("role %s may not go to container %s, which runs no command the policy file can check, in %s",
					role.Name, c.Name, repo)
			}
			switch f.Allows(role.Name, c.Image, command) {
			case policy.Allowed:
			case policy.CommandNotListed:
				return refused("role %s may not run `%s` in %s: container %s", role.Name, strings.Join(command, " "), repo, c.Name)
			default:
				return refused("role %s may not go to %s: container %s runs `%s` in it", role.Name, repo, c.Name, strings.Join(command, " "))
			}
		}
	}
	return Refusal{}, false
}

// installed are the paths at which c runs a program of continuo's own that
// one of r's copy steps installed, mask or continuo-dbt: each program's path
// in the folder each copy step installs into, an absolute clean path, when the
// mounts of the copy step and of c are clean (cleanMounts), the deepest folder
// mounted over that path, in the copy step and in c alike, is the same
// scratch folder at the same mount path, which the copy step writes, and no
// other container of r writes that folder and no input of r is staged into it
// (the stage-in step may run after the copy step), in any Job, one that runs a
// fix's code included, so the program at that path is the one the copy step
// wrote.
func (rs Rules) installed(r recipe.Recipe, c recipe.Container) []string {
	var out []string
	for _, step := range r.Containers {
		folder, ok := rs.installFolder(step)
		if !ok || !cleanMounts(step) || !cleanMounts(c) || path.Clean(folder) != folder || !path.IsAbs(folder) {
			continue
		}
		for _, program := range []string{recipe.MaskProgram, recipe.ContinuoDbtProgram} {
			installed := path.Join(folder, program)
			written, ok := deepestMount(step.Mounts, installed)
			if !ok || written.ReadOnly {
				continue
			}
			read, ok := deepestMount(c.Mounts, installed)
			if !ok || read.Scratch != written.Scratch || read.Path != written.Path {
				continue
			}
			if slices.ContainsFunc(r.Containers, func(other recipe.Container) bool {
				return other.Name != step.Name && writes(other, written.Scratch)
			}) || slices.ContainsFunc(r.Inputs, func(f recipe.File) bool { return f.Scratch == written.Scratch }) {
				continue
			}
			out = append(out, installed)
		}
	}
	return out
}

// cleanMounts reports whether every mount path of c is a clean path
// (path.Clean leaves it as it is: no "." or ".." segment, no doubled or
// trailing "/") and no two of them are one path, so each path names the one
// folder the container runtime mounts there.
func cleanMounts(c recipe.Container) bool {
	seen := map[string]bool{}
	for _, m := range c.Mounts {
		if path.Clean(m.Path) != m.Path || seen[m.Path] {
			return false
		}
		seen[m.Path] = true
	}
	return true
}

// deepestMount returns the mount of mounts whose path holds path most
// closely, the folder the file at path lies in, and false when none holds it.
func deepestMount(mounts []recipe.Mount, file string) (recipe.Mount, bool) {
	var deepest recipe.Mount
	found := false
	for _, m := range mounts {
		if strings.HasPrefix(file, m.Path+"/") && (!found || len(m.Path) > len(deepest.Path)) {
			deepest, found = m, true
		}
	}
	return deepest, found
}

// repository is the repository of image, as the refusal names it: the
// registry host and the path, or image itself when it is no reference.
func repository(image string) string {
	if ref, ok := imageref.Parse(image); ok {
		return ref.String()
	}
	return image
}
