package checks

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// A check Job is a short Job the worker builds from its own settings, never
// from a recipe continuo's side sent, to run one of its start-up checks: it
// pulls continuo's images, signs in to the warehouse with a project's login,
// or tries what a Job pod may reach (the network policy check). It is
// described as a recipe.Recipe, whose Job.Name the adapter
// replaces with a name of its own, and runs under the same pod settings as
// every Job of the worker (the Job ServiceAccount, the Restricted settings,
// each container with a secret role under mask).

// JobLabel marks a check Job, and its pod, with the id of the worker that
// runs it. A check Job carries no recipe.WorkerLabel, so the watch of the
// worker's Jobs, and the attempt owner, never see one.
const JobLabel = "continuo.dev/worker-check"

// Check Jobs' time limits: how long a check Job's pod may take to start a
// container, and how long the Job may run, both from its creation.
const (
	JobStartTimeout = 2 * time.Minute
	JobDeadline     = 3 * time.Minute
)

// JobOutcome is how a check Job ended.
type JobOutcome struct {
	// Problem says why the Job's pod did not end: it was not created, did not
	// start a container within JobStartTimeout, or did not end within
	// JobDeadline. Empty when the pod ended, or a container could not start.
	Problem string
	// Containers are the Job's containers, init containers first, in the
	// recipe's order.
	Containers []ContainerOutcome
}

// ContainerOutcome is how one container of a check Job ended.
type ContainerOutcome struct {
	Name string
	// Image is the container's image.
	Image string
	// Waiting is why the container could not start, as Kubernetes says it
	// ("ErrImagePull: ..."), empty when it started or never had to.
	Waiting string
	// Ended is true once the container ended, with its ExitCode.
	Ended    bool
	ExitCode int32
	// Message is what the container left as its termination message: the end
	// of what it printed when it failed (FallbackToLogsOnError), which mask
	// masked inside the pod.
	Message string
}

// Container returns the outcome of the container named name, and false when
// the Job has none of that name.
func (o JobOutcome) Container(name string) (ContainerOutcome, bool) {
	for _, c := range o.Containers {
		if c.Name == name {
			return c, true
		}
	}
	return ContainerOutcome{}, false
}

// maxProblemBytes bounds one problem text a check reports, and
// maxDetailBytes the part of it that quotes what a container or Kubernetes
// said.
const (
	maxProblemBytes = 2000
	maxDetailBytes  = 400
)

// failure is why the container c, which a check Job ran, did not succeed,
// empty when it ran and exited 0: the reason it could not start, or its exit
// code and what it said (the message of its result block when it printed
// one, else the last line it printed).
func failure(c ContainerOutcome) string {
	switch {
	case c.Waiting != "":
		return "its container " + c.Name + " could not start (" + c.Image + "): " + bounded(c.Waiting, maxDetailBytes)
	case !c.Ended:
		return "its container " + c.Name + " did not run"
	case c.ExitCode == 0:
		return ""
	}
	said := messageOf(c.Message)
	if said == "" {
		return fmt.Sprintf("its container %s exited %d", c.Name, c.ExitCode)
	}
	return fmt.Sprintf("its container %s exited %d: %s", c.Name, c.ExitCode, bounded(said, maxDetailBytes))
}

// messageOf is what a container's termination message says: the message of
// the result block it printed (pkg/validationresult), else its last line that
// is not empty.
func messageOf(message string) string {
	clean, block := validationresult.Split(message)
	if block != "" {
		if r, err := validationresult.Parse([]byte(block)); err == nil && r.Message != "" {
			return r.Message
		}
	}
	lines := strings.Split(strings.TrimSpace(clean), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

// bounded is s cut to at most n bytes, at a character boundary, ending in
// "…" when it was cut.
func bounded(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n - len("…")
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

// maskSetup is the init container that copies mask into folder continuoBin,
// as every recipe's mask-setup step does, from continuo's continuo-dbt image.
func maskSetup(continuoDbt string) recipe.Container {
	return recipe.Container{Name: recipe.MaskSetupContainer, Init: true, Image: continuoDbt,
		Command: recipe.MaskInstallCommand(continuoBinPath), Profile: recipe.ProfileNonroot,
		Mounts: []recipe.Mount{{Scratch: continuoBin, Path: continuoBinPath}, {Scratch: "tmp-" + recipe.MaskSetupContainer, Path: "/tmp"}}}
}

// The scratch folder mask is copied into, and its path in each container.
const (
	continuoBin     = "continuo-bin"
	continuoBinPath = "/continuo-bin"
)

// masked is the command that runs command under the mask maskSetup copied.
func masked(command ...string) []string {
	return append([]string{continuoBinPath + "/" + recipe.MaskProgram, "--"}, command...)
}

// newJob returns the recipe of a check Job of kind, run for project (whose
// secret roles its containers' roles map to), with the size group validation and the
// check Jobs' time limits.
func newJob(kind, project string) recipe.Recipe {
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: kind, Kind: kind, Project: project, SizeGroup: model.SizeGroupValidation,
		StartTimeoutSeconds: uint32(JobStartTimeout / time.Second), DeadlineSeconds: uint32(JobDeadline / time.Second), StopOnStartError: true}}
}

// withScratch adds the scratch folders the containers of r mount to r, each
// once, in the order they are first mounted.
func withScratch(r recipe.Recipe) recipe.Recipe {
	r.Scratch = nil
	for _, c := range r.Containers {
		for _, m := range c.Mounts {
			if !slices.Contains(r.Scratch, m.Scratch) {
				r.Scratch = append(r.Scratch, m.Scratch)
			}
		}
	}
	return r
}
