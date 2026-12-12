// Package recipe is the description of one Job that execution-controller
// writes and the worker follows: its containers, the empty folders they
// share, the files the worker stages in and out of those folders, and its
// time limits. A recipe names Secrets, and keys of Secrets, only by name and
// never holds a password or a storage key. It names each file by an id and
// never by where the file is stored: only execution-controller knows that.
// The one storage address it carries is a python-csv node's S3_ENDPOINT_URL,
// the store the node reads its own CSV source from. Check says whether the
// worker can follow a recipe; Encode and Decode give its JSON form, which
// execution-controller stores with the Run intent.
package recipe

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// Version is the recipe format version execution-controller writes and the
// worker follows; pkg/workerprotocol.RecipeVersion repeats it in Hello.
const Version uint32 = 1

// The kinds of Job a recipe describes: an attempt of a task; the three legs
// of a release check, validation, seed build and compile; a schema Job,
// which creates or drops a release check's candidate schema; and a
// dependents drop, which drops, after a late-binding seed load, the objects
// an operator acknowledged.
const (
	KindTask           = "task"
	KindValidation     = "validation"
	KindSeedBuild      = "seed_build"
	KindCompile        = "compile"
	KindSchema         = "schema"
	KindDependentsDrop = "dependents_drop"
)

// WorkerLabel is the label the worker puts on every Job it creates, and on
// its pod, naming itself, and on a Job it adopts. A recipe never sets it: the
// worker lists and watches its Jobs by it.
const WorkerLabel = "continuo.dev/worker"

// The labels that name the attempt a task's or a release check leg's Job
// runs: AppLabel=JobApp on each, TaskLabel and AttemptLabel on a task's
// attempt (the task's id and the attempt's number), ModeLabel on a release
// check leg's node (the leg's mode). An execution-controller of an earlier
// version gave the Jobs it created itself the same labels, which the worker
// adopts those Jobs by.
const (
	AppLabel     = "app"
	JobApp       = "dbt-job"
	TaskLabel    = "task-id"
	AttemptLabel = "attempt"
	ModeLabel    = "mode"
)

// RunLabel is the label of an attempt's Job, and of its pod, that names the
// attempt's run: the worker stops every Job that carries a run's id when a
// StopRun of that run reaches it, and refuses a later Run whose recipe names
// that run.
const RunLabel = "run-id"

// The names of the containers the worker adds to the pod of a recipe that
// names files: StageInContainer, first, stages the inputs into their scratch
// folders, and StageOutContainer, after the recipe's last container, stages
// the outputs out of theirs. A recipe names no container of its own so.
const (
	StageInContainer  = "stage-in"
	StageOutContainer = "stage-out"
)

// MaxCacheKeyBytes bounds a File's CacheKey.
const MaxCacheKeyBytes = 256

// MaxStampNameBytes bounds each part of a File's StampName.
const MaxStampNameBytes = 512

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
	// Inputs are the files the worker stages into their scratch folders
	// before the first container runs, Outputs the files it stages out of
	// theirs after the last container ended.
	Inputs  []File
	Outputs []File
}

// File is one file the worker stages for the Job. The worker asks
// execution-controller for an input, and hands it an output, by the file's
// ID; execution-controller alone knows where the file is stored.
type File struct {
	// ID names the file in the recipe and on the worker connection: 1 to 63
	// lowercase letters, digits or '-', starting and ending with a letter or
	// a digit.
	ID string
	// Scratch is the scratch folder the file is in, and Name its name there:
	// a plain file name, never a path.
	Scratch string
	Name    string
	// Optional marks an input the Job runs without when the store holds no
	// such file or it cannot be fetched, and an output that is not missing
	// when the containers did not write it.
	Optional bool
	// CacheKey is set on an input that never changes: the worker keeps one
	// copy of it under this key, so every attempt that names the key shares
	// one download. It names no storage address. Empty on an output.
	CacheKey string
	// StampName is the name the worker stamps an output under, and the name an
	// input's stamp must have been made under. Every output names one; an
	// input that names none is a file continuo's side wrote, never one a Job
	// produced.
	StampName StampName
	// Archive marks an output that is a tar archive: the worker stamps each
	// of its members under StampName.Member of the member's name, and
	// execution-controller keeps each member as a file of its own.
	Archive bool
}

// StampName names what a stamp covers besides a file's bytes and the worker's
// tenant: Release, the release the file belongs to, empty for a file of no
// release (the parse cache of an image, which every release of that image
// shares), and Path, the file's path among the files of its release. A
// StampName with no Path names no stamp.
type StampName struct {
	Release string
	Path    string
}

// String is the stamp name as a person reads it: "release <release>, path
// <path>", or "path <path>" for a file of no release.
func (s StampName) String() string {
	if s.Release == "" {
		return "path " + s.Path
	}
	return "release " + s.Release + ", path " + s.Path
}

// Named reports whether s names a stamp.
func (s StampName) Named() bool { return s.Path != "" }

// Member is the stamp name of the member name of an archive stamped under s.
func (s StampName) Member(name string) StampName {
	return StampName{Release: s.Release, Path: s.Path + "/" + name}
}

// check returns what is wrong with s, the stamp name of file id: a release
// with no path, and a part longer than MaxStampNameBytes or holding a control
// character.
func (s StampName) check(id string) []error {
	var problems []error
	if s.Release != "" && s.Path == "" {
		problems = append(problems, fmt.Errorf("file %q names the stamp release %q but no stamp path", id, s.Release))
	}
	for _, part := range []string{s.Release, s.Path} {
		switch {
		case len(part) > MaxStampNameBytes:
			problems = append(problems, fmt.Errorf("file %q has a stamp name whose release or path is longer than %d bytes", id, MaxStampNameBytes))
		case strings.ContainsFunc(part, unicode.IsControl):
			problems = append(problems, fmt.Errorf("file %q has a stamp name with a control character", id))
		}
	}
	return problems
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
	// Fix marks a Job of a fix's release check that lays the fix's code, which
	// no person has reviewed, over the project: the worker's stamp and
	// shared-folder rules do not apply to it.
	Fix bool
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
// without a name or an image, or named as a container the worker adds
// (StageInContainer, StageOutContainer), a profile not in Profiles, a secret
// key without an environment name, a Secret or a key, or whose environment
// name the container already sets, a mount of a scratch folder r does not
// name or at a path that is not absolute, or a file (File) with an id that is
// no plain word or that another file has, in a scratch folder r does not
// name, with a name that is no plain file name, at the place of another
// file, or with a cache key that is too long or on an output.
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
	problems = append(problems, r.checkFiles(scratch)...)
	return errors.Join(problems...)
}

// fileID is the form of a File's ID.
var fileID = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// checkFiles returns what is wrong with r's inputs and outputs, given its
// scratch folders.
func (r Recipe) checkFiles(scratch map[string]bool) []error {
	var problems []error
	ids, places := map[string]bool{}, map[string]bool{}
	for _, list := range []struct {
		files  []File
		output bool
	}{{r.Inputs, false}, {r.Outputs, true}} {
		for _, f := range list.files {
			switch {
			case !fileID.MatchString(f.ID):
				problems = append(problems, fmt.Errorf("the file id %q is not 1 to 63 lowercase letters, digits or '-'", f.ID))
			case ids[f.ID]:
				problems = append(problems, fmt.Errorf("two files have the id %q", f.ID))
			}
			ids[f.ID] = true
			if !scratch[f.Scratch] {
				problems = append(problems, fmt.Errorf("file %q is in %q, which the recipe's scratch folders do not name", f.ID, f.Scratch))
			}
			if f.Name == "" || f.Name == "." || f.Name == ".." || strings.ContainsAny(f.Name, "/\\\x00") {
				problems = append(problems, fmt.Errorf("file %q is named %q, not a plain file name", f.ID, f.Name))
			}
			place := f.Scratch + "/" + f.Name
			if places[place] {
				problems = append(problems, fmt.Errorf("two files are at %s", place))
			}
			places[place] = true
			switch {
			case list.output && f.CacheKey != "":
				problems = append(problems, fmt.Errorf("output %q has a cache key, which only an input has", f.ID))
			case len(f.CacheKey) > MaxCacheKeyBytes:
				problems = append(problems, fmt.Errorf("file %q has a cache key longer than %d bytes", f.ID, MaxCacheKeyBytes))
			}
			switch {
			case list.output && !f.StampName.Named():
				problems = append(problems, fmt.Errorf("output %q names no stamp, and the worker stamps every output", f.ID))
			case !list.output && f.Archive:
				problems = append(problems, fmt.Errorf("input %q is marked as an archive, which only an output is", f.ID))
			}
			problems = append(problems, f.StampName.check(f.ID)...)
		}
	}
	return problems
}

// check returns what is wrong with c, given the scratch folders of its
// recipe and the names of the containers before it, to which it adds its own.
func (c Container) check(scratch, names map[string]bool) []error {
	var problems []error
	switch {
	case c.Name == "":
		problems = append(problems, errors.New("a container has no name"))
	case c.Name == StageInContainer || c.Name == StageOutContainer:
		problems = append(problems, fmt.Errorf("a container is named %q, as a container the worker adds", c.Name))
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
