// Package rules holds the worker's rules about what a recipe may ask for and
// what the containers of a pod may receive and write, which it checks from a
// recipe and the worker's settings alone, knowing nothing of dbt or node
// kinds. A container "with a secret" is one that names a secret role; its
// secrets are its roles (recipe.Role.String), which within one Job, of one
// project, each map to one Secret.
//
//   - Images: every image is named by a sha256 digest, so no one can move it to
//     other content (image_without_digest), and lies under a repository the
//     worker's settings allow (image_not_allowed).
//   - Time: the Job's deadline, its wait for a machine included, is at most
//     the worker's maximum (deadline_over_cap).
//   - Size: the memory and the CPU a team's node asks for (recipe.Job.Asked)
//     are at most the maximum Job size of the recipe's project
//     (job_size_over_maximum), which an admin changes while the worker runs.
//   - Secret roles: every role a container names maps to a Secret for the
//     recipe's project in the worker's settings (unknown_secret_role). There
//     is no default login: a project with no mapping runs no container that
//     names a role.
//   - Stamped files: a file a container with a secret reads reaches it only
//     once its stamp matched (domain/stamp), so code changed on continuo's
//     side never runs with the tenant's login. Two kinds of container are left
//     out: those of a Job that runs a fix's code (recipe.Job.Fix), the compile
//     of a fix's release check and each Job in which the fixed project's own dbt
//     builds a node, which lay code no person has reviewed over the project by design, and those of continuo's own images, which
//     read a file the recipe names no stamp for (one continuo's side wrote,
//     such as a Python node's spec) only as data.
//   - Shared folders: a scratch folder a container with a secret reads is
//     written only by the worker's own steps (stage-in, stage-out and the
//     mask-setup copy of mask and continuo-dbt), by containers that carry every secret of that
//     container or by the empty SQL step (recipe.EmptySQLContainer), outside a
//     Job that runs a fix's code; otherwise a container whose
//     command nothing checks could write a file the container with the login
//     then runs. The empty SQL step turns a file into the one the container
//     with the login runs, so the worker knows it by its image, command and
//     settings, and takes it only when no other container writes a folder it
//     mounts and its files' stamps match. A recipe that breaks it is refused with folder_refused.
//   - Stamped outputs: the worker stamps only a file that it, or a container
//     with a secret role, wrote. A recipe that names a stamp name for an
//     output whose scratch folder a container writes that carries no secret
//     role and is none of the worker's own steps is refused with
//     stamp_refused, in every Job, one that runs a fix's code included: the
//     stamp would vouch for a file a command nothing checks may have written,
//     which a container with the login in another Job then reads as matching.
//   - Masking: a container with a secret runs its command under the mask the
//     recipe's mask-setup step installed (`<folder>/mask -- <command>`), so a
//     secret value it prints is masked before the line leaves the pod; any
//     other recipe is refused with mask_missing, in every Job, one that runs a
//     fix's code included.
package rules

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/imageref"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
)

// Rules are the worker's rules, with the images of continuo's own it knows.
type Rules struct {
	// ContinuoDbt is continuo's continuo-dbt image (CONTINUO_DBT_IMAGE),
	// which holds mask and continuo-dbt: a container of it that runs
	// "/mask install <folder>" (mask-setup) copies both into the pod, one of
	// the worker's own steps.
	ContinuoDbt string
	// ContinuoImages lists continuo's own images that read a file continuo's side
	// wrote only as data, and whose empty SQL step it takes (CONTINUO_IMAGES).
	ContinuoImages []string
	// AllowedImages are the repositories the images of a recipe may come from
	// (WORKER_ALLOWED_IMAGES): a registry host, a host and a path, or a Docker
	// Hub namespace with no host ("acme" is docker.io/acme). An image passes
	// when its repository lies in one of them or below it. None allows no
	// image.
	AllowedImages []string
	// MaxDeadlineSeconds is the longest deadline a recipe may give its Job, its
	// wait for a machine included (recipe.Job.Lifetime,
	// WORKER_MAX_DEADLINE_SECONDS); 0 allows none.
	MaxDeadlineSeconds uint32
	// SecretRoles maps each project's secret roles to Secrets
	// (WORKER_SECRET_ROLES); none maps no role.
	SecretRoles secretroles.Map
}

// Check returns the first rule r breaks, and true, checking in this order:
// every image is named by a sha256 digest (image_without_digest), every image
// lies under an allowed repository (image_not_allowed), the Job's deadline is
// at most MaxDeadlineSeconds (deadline_over_cap), the size its node asks for is
// at most the project's in most (job_size_over_maximum), every role of a
// container maps to a Secret for the Job's project (unknown_secret_role), the
// shared folders (Folders), the stamped outputs (Stamps) and masking (Mask). The
// zero Rules allow no image, no deadline and no role.
func (rs Rules) Check(r recipe.Recipe, most pkgmodel.MaxJobSizes) (Refusal, bool) {
	for _, c := range r.Containers {
		if _, digest, _ := strings.Cut(c.Image, "@"); !imageref.SHA256Digest.MatchString(digest) {
			return Refusal{Rule: pkgmodel.WorkerRefusalImageWithoutDigest, Text: fmt.Sprintf(
				"container %s runs the image %s, which names no sha256 digest", c.Name, c.Image)}, true
		}
	}
	for _, c := range r.Containers {
		if !rs.allowed(c.Image) {
			// The text names the setting, not its repositories: it reaches
			// continuo's side, which keeps no list of the tenant's registries.
			return Refusal{Rule: pkgmodel.WorkerRefusalImageNotAllowed, Text: fmt.Sprintf(
				"container %s runs the image %s, which is under none of the repositories the worker allows (WORKER_ALLOWED_IMAGES)",
				c.Name, c.Image)}, true
		}
	}
	if deadline := r.Job.Lifetime(); deadline > time.Duration(rs.MaxDeadlineSeconds)*time.Second {
		// The text names the setting, not its value, as image_not_allowed does:
		// it reaches continuo's side, which keeps none of the worker's settings.
		return Refusal{Rule: pkgmodel.WorkerRefusalDeadlineOverCap, Text: fmt.Sprintf(
			"the Job's deadline of %d seconds is over the worker's maximum (WORKER_MAX_DEADLINE_SECONDS)", deadline/time.Second)}, true
	}
	if over := most.Exceeded(r.Job.Project, r.Job.Asked); over != "" {
		// The text holds the maximum, which the worker tells continuo's side.
		return Refusal{Rule: pkgmodel.WorkerRefusalJobSizeOverMaximum,
			Text: "the node " + over + "; an admin can raise it (worker.maxJobSize)"}, true
	}
	for _, c := range r.Containers {
		for _, role := range c.Roles {
			if _, ok := rs.SecretRoles.Find(r.Job.Project, role); !ok {
				// The text names the setting, the role and the project, all of
				// which continuo's side knows, and no Secret of the tenant's.
				return Refusal{Rule: pkgmodel.WorkerRefusalUnknownSecretRole, Text: fmt.Sprintf(
					"container %s names the role %s, which the worker's settings (WORKER_SECRET_ROLES) map to no Secret for the project %s",
					c.Name, role, r.Job.Project)}, true
			}
		}
	}
	if refusal, refused := rs.Folders(r); refused {
		return refusal, true
	}
	if refusal, refused := rs.Stamps(r); refused {
		return refusal, true
	}
	return rs.Mask(r)
}

// Mask returns the refusal of r, and true, when a container that carries a
// secret role does not run its command under mask: its command is not
// `<program> -- <command>` with a command after the separator, where
// <program> is a mask one of r's mask-setup steps installed and the
// container reads from that step's folder (installed): mask_missing, naming
// the first such container, in the order of r's containers, and its first
// role. It applies in every Job, one that runs a fix's code included. A
// container with no role is not checked.
func (rs Rules) Mask(r recipe.Recipe) (Refusal, bool) {
	for _, c := range r.Containers {
		if len(c.Roles) == 0 {
			continue
		}
		if !rs.runsUnderMask(r, c) {
			return Refusal{Rule: pkgmodel.WorkerRefusalMaskMissing, Text: fmt.Sprintf(
				"container %s carries the role %s and does not run its command under mask, as the %s step installs it",
				c.Name, c.Roles[0], recipe.MaskSetupContainer)}, true
		}
	}
	return Refusal{}, false
}

// allowed reports whether the image lies under one of AllowedImages; an image
// or an entry that does not follow the reference grammar matches nothing.
func (rs Rules) allowed(image string) bool {
	ref, ok := imageref.Parse(image)
	if !ok {
		return false
	}
	return slices.ContainsFunc(rs.AllowedImages, func(entry string) bool {
		repo, ok := imageref.ParseRepository(entry)
		return ok && ref.Under(repo)
	})
}

// Refusal is a rule a recipe breaks: its word and a sentence for a person.
type Refusal struct {
	Rule pkgmodel.WorkerRefusal
	Text string
}

// Sentence is the refusal as an exit record's platform text says it:
// "refused (<rule>): <text>".
func (r Refusal) Sentence() string { return "refused (" + string(r.Rule) + "): " + r.Text }

// Folders returns the refusal of r, and true, when a container writes a
// scratch folder that a container with a secret role reads, without being one
// of the worker's own steps or the empty SQL step (emptySQLStep), or carrying
// every role of that container, outside a Job that runs a fix's code:
// folder_refused, naming the first such writer, in the order of r's
// containers.
func (rs Rules) Folders(r recipe.Recipe) (Refusal, bool) {
	if r.Job.Fix {
		return Refusal{}, false
	}
	for _, reader := range r.Containers {
		held := Roles(reader)
		if len(held) == 0 {
			continue
		}
		for _, m := range reader.Mounts {
			for _, writer := range r.Containers {
				if writer.Name == reader.Name || !writes(writer, m.Scratch) || rs.copyStep(writer) || rs.emptySQLStep(r, writer) {
					continue
				}
				if missing := missingRole(held, Roles(writer)); missing != "" {
					return Refusal{Rule: pkgmodel.WorkerRefusalFolderRefused, Text: fmt.Sprintf(
						"container %s writes the folder %s, which container %s reads with the role %s",
						writer.Name, m.Scratch, reader.Name, missing)}, true
				}
			}
		}
	}
	return Refusal{}, false
}

// Stamps returns the refusal of r, and true, when r names a stamp name for an
// output whose scratch folder a container writes that carries no secret role
// and is not one of the worker's own steps, in any Job, one that runs a fix's
// code included: stamp_refused, naming the first such container, in the order
// of r's containers, the folder and the output.
func (rs Rules) Stamps(r recipe.Recipe) (Refusal, bool) {
	for _, writer := range r.Containers {
		if len(writer.Roles) > 0 || rs.copyStep(writer) {
			continue
		}
		for _, out := range r.Outputs {
			if out.StampName.Named() && writes(writer, out.Scratch) {
				return Refusal{Rule: pkgmodel.WorkerRefusalStampRefused, Text: fmt.Sprintf(
					"container %s writes the folder %s, which holds the output %s the recipe asks to stamp, and it carries no secret role",
					writer.Name, out.Scratch, out.ID)}, true
			}
		}
	}
	return Refusal{}, false
}

// Stamped returns the ids of r's inputs that reach a container with a role
// only once their stamp matched: every input such a container reads, outside
// a Job that runs a fix's code, but one the recipe names no stamp for that only
// containers of continuo's own images read with a role; and every input the
// empty SQL step reads, which it hands on to such a container.
func (rs Rules) Stamped(r recipe.Recipe) map[string]bool {
	out := map[string]bool{}
	if r.Job.Fix {
		return out
	}
	for _, f := range r.Inputs {
		readers, ownOnly := 0, true
		for _, c := range r.Containers {
			if !mounts(c, f.Scratch) {
				continue
			}
			if c.RunsEmptySQL() {
				out[f.ID] = true
			}
			if len(Roles(c)) == 0 {
				continue
			}
			readers++
			if !rs.continuoImage(c.Image) {
				ownOnly = false
			}
		}
		if readers > 0 && (f.StampName.Named() || !ownOnly) {
			out[f.ID] = true
		}
	}
	return out
}

// runsUnderMask reports whether c runs its command under a mask one of r's
// copy steps installed: `<program> -- <command>`, read as the policy file
// reads a wrapper (recipe.WrappedCommand), with no option before the
// separator and a command after it, <program> mask's path in a copy step's
// folder that c reads from that step's folder (installed).
func (rs Rules) runsUnderMask(r recipe.Recipe, c recipe.Container) bool {
	if len(c.Command) == 0 || path.Base(c.Command[0]) != recipe.MaskProgram || !slices.Contains(rs.installed(r, c), c.Command[0]) {
		return false
	}
	options, command, ok := recipe.WrappedCommand(c.Command[1:])
	return ok && len(options) == 0 && len(command) > 0
}

// copyStep reports whether c is the worker's own step that copies mask and
// continuo-dbt into the pod: continuo's continuo-dbt image running mask's
// install command, which writes nothing but the two programs.
func (rs Rules) copyStep(c recipe.Container) bool {
	_, ok := rs.installFolder(c)
	return ok
}

// emptySQLStep reports whether c is r's empty SQL step, which may write a
// folder a container with a role reads: one of continuo's own images that runs
// the step and nothing else (recipe.Container.RunsEmptySQL), with no other
// container writing a folder it mounts.
func (rs Rules) emptySQLStep(r recipe.Recipe, c recipe.Container) bool {
	if !c.RunsEmptySQL() || !rs.continuoImage(c.Image) {
		return false
	}
	return !slices.ContainsFunc(r.Containers, func(other recipe.Container) bool {
		return other.Name != c.Name && slices.ContainsFunc(c.Mounts, func(m recipe.Mount) bool { return writes(other, m.Scratch) })
	})
}

// continuoImage reports whether image is one of ContinuoImages.
func (rs Rules) continuoImage(image string) bool {
	return slices.ContainsFunc(rs.ContinuoImages, func(own string) bool { return sameImage(own, image) })
}

// installFolder returns the folder into which c, when it is the worker's own
// copy step (recipe.MaskSetupContainer: "/mask install <folder>" in
// continuo's continuo-dbt image), installs mask and continuo-dbt, and whether
// it is.
func (rs Rules) installFolder(c recipe.Container) (string, bool) {
	install := recipe.MaskInstallCommand("")
	if rs.ContinuoDbt == "" || !sameImage(rs.ContinuoDbt, c.Image) ||
		len(c.Command) != len(install) || !slices.Equal(c.Command[:2], install[:2]) {
		return "", false
	}
	return c.Command[2], true
}

// Roles are the roles c names (recipe.Role.String), sorted and each named
// once.
func Roles(c recipe.Container) []string {
	out := make([]string, 0, len(c.Roles))
	for _, role := range c.Roles {
		out = append(out, role.String())
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// missingRole is the first of held that has does not hold, or "".
func missingRole(held, has []string) string {
	for _, s := range held {
		if !slices.Contains(has, s) {
			return s
		}
	}
	return ""
}

// mounts reports whether c mounts the scratch folder.
func mounts(c recipe.Container, scratch string) bool {
	return slices.ContainsFunc(c.Mounts, func(m recipe.Mount) bool { return m.Scratch == scratch })
}

// writes reports whether c mounts the scratch folder writable.
func writes(c recipe.Container, scratch string) bool {
	return slices.ContainsFunc(c.Mounts, func(m recipe.Mount) bool { return m.Scratch == scratch && !m.ReadOnly })
}

// sameImage reports whether the references a and b name the same image: the
// same reference, or the same repository at the same digest, whatever tag
// either names beside it.
func sameImage(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	repoA, digestA := splitDigest(a)
	repoB, digestB := splitDigest(b)
	return digestA != "" && digestA == digestB && repoA == repoB
}

// splitDigest returns the repository of ref, without its tag, and its
// digest, empty when it names none.
func splitDigest(ref string) (string, string) {
	name, digest, _ := strings.Cut(ref, "@")
	if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
		name = name[:i]
	}
	return name, digest
}
