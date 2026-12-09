// Package recipe is the description of one Job that execution-controller
// writes and the worker follows: its containers, the empty folders they
// share and its time limits. A recipe names Secrets, and keys of Secrets, only
// by name and never holds a password or a storage key. The one storage address
// it carries is a python-csv node's S3_ENDPOINT_URL, the store the node reads
// its own CSV source from. Check says whether
// the worker can follow a recipe; Encode and Decode give its JSON form, which
// execution-controller stores with the Run intent.
package recipe

import (
	"errors"
	"fmt"
	"path"
	"slices"
)

// Version is the recipe format version execution-controller writes and the
// worker follows; pkg/workerprotocol.RecipeVersion repeats it in Hello.
const Version uint32 = 1

// KindTask is the kind of the Job of an attempt of a task.
const KindTask = "task"

// WorkerLabel is the label the worker puts on every Job it creates, and on
// its pod, naming itself. A recipe never sets it: execution-controller's own
// Job watch leaves the Jobs that carry it to the worker.
const WorkerLabel = "continuo.dev/worker"

// RunLabel is the label of an attempt's Job, and of its pod, that names the
// attempt's run: the worker stops every Job that carries a run's id when a
// StopRun of that run reaches it, and refuses a later Run whose recipe names
// that run.
const RunLabel = "run-id"

// Profile is a container's security profile.
type Profile string

const (
	// ProfileNonroot runs one of continuo's own images as user 65532 with a
	// read-only root filesystem.
	ProfileNonroot Profile = "nonroot"
	// ProfileBase runs a team's image as the user the image names, with a
	// read-only root filesystem.
	ProfileBase Profile = "base"
	// ProfileBaseWritableRoot is ProfileBase with a writable root filesystem.
	ProfileBaseWritableRoot Profile = "base_writable_root"
)

// Profiles lists every Profile.
func Profiles() []Profile {
	return []Profile{ProfileNonroot, ProfileBase, ProfileBaseWritableRoot}
}

// Recipe describes the one Job of an attempt.
type Recipe struct {
	Version uint32
	Job     Job
	// Scratch names the empty folders the containers share.
	Scratch []string
	// Containers lists every init container, in the order they run, then the
	// one main container.
	Containers []Container
}

// Job is the Job's own part of a recipe.
type Job struct {
	Name string
	Kind string
	// Labels go on the Job and on its pod.
	Labels map[string]string
	// StartTimeoutSeconds is how long the pod may take, from the Job's
	// creation, to start any container; DeadlineSeconds how long the Job may
	// run, from its creation.
	StartTimeoutSeconds uint32
	DeadlineSeconds     uint32
	// StopOnStartError ends the attempt at once on a start error that never
	// resolves by itself, such as an image that cannot be pulled.
	StopOnStartError bool
}

// Container is one container of the pod.
type Container struct {
	Name string
	Init bool
	// Image is the image, by digest when the release recorded one.
	Image string
	// Command is what the container runs, empty for the image's own command.
	Command []string
	Env     []EnvVar
	// Secrets name the Secrets whose keys become the container's environment.
	Secrets []string
	// SecretKeys name single keys of Secrets, each of which becomes one
	// environment value of the container, after Env.
	SecretKeys []SecretKey
	Mounts     []Mount
	Profile    Profile
}

// SecretKey is one environment value of a container that Kubernetes reads
// from the key Key of the Secret Secret: the recipe names both, never the
// value.
type SecretKey struct {
	Env    string
	Secret string
	Key    string
}

// EnvVar is one plain environment value.
type EnvVar struct {
	Name  string
	Value string
}

// Mount mounts the scratch folder Scratch at Path.
type Mount struct {
	Scratch  string
	Path     string
	ReadOnly bool
}

// Main returns the recipe's main container: the last one, which Check
// requires to be the only container that is not an init container.
func (r Recipe) Main() Container {
	if len(r.Containers) == 0 {
		return Container{}
	}
	return r.Containers[len(r.Containers)-1]
}

// Check returns why the worker cannot follow r, or nil when it can: another
// format version, a Job without a name, a start timeout or a deadline, a
// label the worker sets itself, a scratch folder named twice, no main
// container or one that is not last, two containers of one name, a container
// without a name or an image, a profile not in Profiles, a secret key without
// an environment name, a Secret or a key, or whose environment name the
// container already sets, or a mount of a scratch folder r does not name or at
// a path that is not absolute.
func (r Recipe) Check() error {
	var problems []error
	if r.Version != Version {
		problems = append(problems, fmt.Errorf("recipe version %d, not %d", r.Version, Version))
	}
	if r.Job.Name == "" {
		problems = append(problems, errors.New("the Job has no name"))
	}
	if r.Job.StartTimeoutSeconds == 0 {
		problems = append(problems, errors.New("the Job has no start timeout"))
	}
	if r.Job.DeadlineSeconds == 0 {
		problems = append(problems, errors.New("the Job has no deadline"))
	}
	if _, set := r.Job.Labels[WorkerLabel]; set {
		problems = append(problems, fmt.Errorf("the recipe sets the label %s, which the worker sets itself", WorkerLabel))
	}
	scratch := map[string]bool{}
	for _, s := range r.Scratch {
		if scratch[s] {
			problems = append(problems, fmt.Errorf("the scratch folder %q is named twice", s))
		}
		scratch[s] = true
	}
	names := map[string]bool{}
	mains := 0
	for i, c := range r.Containers {
		if !c.Init {
			mains++
			if i != len(r.Containers)-1 {
				problems = append(problems, fmt.Errorf("the main container %q is not the last container", c.Name))
			}
		}
		problems = append(problems, c.check(scratch, names)...)
	}
	if mains != 1 {
		problems = append(problems, fmt.Errorf("%d main containers, not 1", mains))
	}
	return errors.Join(problems...)
}

// check returns what is wrong with c, given the scratch folders of its
// recipe and the names of the containers before it, to which it adds its own.
func (c Container) check(scratch, names map[string]bool) []error {
	var problems []error
	switch {
	case c.Name == "":
		problems = append(problems, errors.New("a container has no name"))
	case names[c.Name]:
		problems = append(problems, fmt.Errorf("two containers are named %q", c.Name))
	}
	names[c.Name] = true
	if c.Image == "" {
		problems = append(problems, fmt.Errorf("container %q has no image", c.Name))
	}
	if !slices.Contains(Profiles(), c.Profile) {
		problems = append(problems, fmt.Errorf("container %q has the unknown profile %q", c.Name, c.Profile))
	}
	envNames := map[string]bool{}
	for _, e := range c.Env {
		envNames[e.Name] = true
	}
	for _, k := range c.SecretKeys {
		switch {
		case k.Env == "" || k.Secret == "" || k.Key == "":
			problems = append(problems, fmt.Errorf("container %q names a secret key without an environment name, a Secret or a key", c.Name))
		case envNames[k.Env]:
			problems = append(problems, fmt.Errorf("container %q sets %s twice", c.Name, k.Env))
		}
		envNames[k.Env] = true
	}
	for _, m := range c.Mounts {
		if !scratch[m.Scratch] {
			problems = append(problems, fmt.Errorf("container %q mounts %q, which the recipe's scratch folders do not name", c.Name, m.Scratch))
		}
		if !path.IsAbs(m.Path) {
			problems = append(problems, fmt.Errorf("container %q mounts %q at %q, not an absolute path", c.Name, m.Scratch, m.Path))
		}
	}
	return problems
}
