package rules

import (
	"fmt"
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
// container runs once its wrappers are read (policy.Command): continuo-dbt
// is a wrapper where the worker's own copy step installs it (wrappers). A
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
		command, ok := policy.Command(c.Command, rs.wrappers(r, c))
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

// wrappers are the paths at which c runs continuo-dbt as a wrapper: the path
// each of r's copy steps installs it at, when c mounts the scratch folder the
// copy step writes it into where the copy step mounts that folder, and no
// other container of r writes that folder, in any Job, one that runs a fix's
// code included, so the program at that path is the one the copy step wrote.
func (rs Rules) wrappers(r recipe.Recipe, c recipe.Container) []string {
	var out []string
	for _, step := range r.Containers {
		installed, ok := rs.installPath(step)
		if !ok {
			continue
		}
		for _, m := range step.Mounts {
			reads := slices.ContainsFunc(c.Mounts, func(cm recipe.Mount) bool { return cm.Scratch == m.Scratch && cm.Path == m.Path })
			if m.ReadOnly || !reads || !strings.HasPrefix(installed, strings.TrimSuffix(m.Path, "/")+"/") {
				continue
			}
			if !slices.ContainsFunc(r.Containers, func(other recipe.Container) bool {
				return other.Name != step.Name && writes(other, m.Scratch)
			}) {
				out = append(out, installed)
			}
		}
	}
	return out
}

// repository is the repository of image, as the refusal names it: the
// registry host and the path, or image itself when it is no reference.
func repository(image string) string {
	if ref, ok := imageref.Parse(image); ok {
		return ref.String()
	}
	return image
}
