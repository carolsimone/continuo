package recipes

import (
	"fmt"
	"os"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// pod is what a recipe holds of a Job's pod, as a builder lays it out: its
// scratch folders, in the order they are added, its init containers, in the
// order they run, and its main container. Each container names one of the
// recipe's profiles, which the worker turns into Kubernetes' Restricted
// settings: recipe.ProfileNonroot for continuo's own images
// (continuo-python-runtime-<engine>, s3-sidecar, continuo-dbt), which write
// only into the pod's scratch folders and their termination message;
// recipe.ProfileBase for a team-image container that has a scratch folder for
// every place it writes (a dbt container's target and log folders, the
// compile extras' shared folder), run as the user the image names, which must
// be a number other than 0; and recipe.ProfileBaseWritableRoot for a Python
// node's container, whose code writes where it chooses. No container sets its
// working folder, so each starts in the one its image names.
type pod struct {
	scratch []string
	inits   []recipe.Container
	main    recipe.Container
}

// containers returns every container of p, init containers first, for a
// step that changes each one.
func (p *pod) containers() []*recipe.Container {
	out := make([]*recipe.Container, 0, len(p.inits)+1)
	for i := range p.inits {
		out = append(out, &p.inits[i])
	}
	return append(out, &p.main)
}

// recipe returns the recipe of p: its scratch folders and its containers,
// each init container marked as one, then the main container. The Job's own
// part and the files the worker stages are the caller's to add.
func (p pod) recipe() recipe.Recipe {
	r := recipe.Recipe{Version: recipe.Version, Scratch: p.scratch}
	for _, c := range p.inits {
		c.Init = true
		r.Containers = append(r.Containers, c)
	}
	r.Containers = append(r.Containers, p.main)
	return r
}

// readOnlyRoot reports whether a container of profile runs on a read-only
// root filesystem.
func readOnlyRoot(profile recipe.Profile) bool {
	return profile == recipe.ProfileNonroot || profile == recipe.ProfileBase
}

// tmpDir is where a container with a read-only root filesystem finds a
// writable folder for temporary files, as programs expect of /tmp.
const tmpDir = "/tmp"

// withTmps gives every container of p, init or main, that runs on a read-only
// root filesystem a /tmp of its own: the tmp-<container> scratch folder, which
// no other container mounts, so a library that writes a temporary file works
// and no container hands another one a file through it. Every builder calls it
// last, once each container has its profile.
func withTmps(p *pod) {
	for _, c := range p.containers() {
		if !readOnlyRoot(c.Profile) {
			continue
		}
		name := "tmp-" + c.Name
		p.scratch = append(p.scratch, name)
		c.Mounts = append(c.Mounts, recipe.Mount{Scratch: name, Path: tmpDir})
	}
}

// setEnv sets name to value in c's environment, replacing the value it holds.
func setEnv(c *recipe.Container, name, value string) {
	for i := range c.Env {
		if c.Env[i].Name == name {
			c.Env[i].Value = value
			return
		}
	}
	c.Env = append(c.Env, recipe.EnvVar{Name: name, Value: value})
}

// withStorageKeys gives c the environment of a container that reads
// continuo's object store itself: the endpoint and region as values, after
// every value c already has, and, when JOB_S3_SECRET_NAME names a Secret, the
// access key pair as keys of that Secret (JOB_S3_ACCESS_KEY_ID_KEY and
// JOB_S3_SECRET_ACCESS_KEY_KEY, defaulting to the variable names). A recipe
// never holds a key as a value; without a Job Secret the container carries no
// key and the SDK's default credential chain applies. S3_BUCKET is left out:
// a container that reads the store takes the bucket from the URI it reads.
func withStorageKeys(c *recipe.Container) {
	c.Env = append(c.Env,
		recipe.EnvVar{Name: "S3_ENDPOINT_URL", Value: os.Getenv("S3_ENDPOINT_URL")},
		recipe.EnvVar{Name: "AWS_DEFAULT_REGION", Value: os.Getenv("AWS_DEFAULT_REGION")},
	)
	secret := os.Getenv("JOB_S3_SECRET_NAME")
	if secret == "" {
		return
	}
	c.SecretKeys = append(c.SecretKeys,
		recipe.SecretKey{Env: "AWS_ACCESS_KEY_ID", Secret: secret,
			Key: pkgconfig.EnvOrDefault("JOB_S3_ACCESS_KEY_ID_KEY", "AWS_ACCESS_KEY_ID")},
		recipe.SecretKey{Env: "AWS_SECRET_ACCESS_KEY", Secret: secret,
			Key: pkgconfig.EnvOrDefault("JOB_S3_SECRET_ACCESS_KEY_KEY", "AWS_SECRET_ACCESS_KEY")},
	)
}

// warehouseSecret returns the name of the operator-owned warehouse Secret
// (VALIDATION_WAREHOUSE_SECRET), whose keys become the environment of every
// container that reaches the warehouse. dbt team profiles read the Secret's
// engine-native keys (POSTGRES_*, TRINO_*, ...) directly; execution-controller
// forwards no warehouse connection of its own. The compile's parse containers
// and the dbt container of every dbt task and seed build get this same
// Secret: a parse cache made under one connection is never reused under
// another, so connections that drift apart leave every staged parse cache
// unused. An install that names no Secret is refused permanently, naming
// subject.
func warehouseSecret(subject string) (string, error) {
	name := os.Getenv("VALIDATION_WAREHOUSE_SECRET")
	if name == "" {
		return "", fmt.Errorf("%w: validation warehouse secret not configured (set VALIDATION_WAREHOUSE_SECRET) for %s",
			events.ErrPermanent, subject)
	}
	return name, nil
}

// validationImage returns VALIDATION_IMAGE, the engine's
// continuo-python-runtime-<engine> image, which the SRE chooses at deploy
// time (Helm or compose). execution-controller bakes in no engine, since a
// default would force one, so an unset image is an error wrapping
// events.ErrPermanent that names what needed it (purpose).
func validationImage(purpose string) (string, error) {
	image := os.Getenv("VALIDATION_IMAGE")
	if image == "" {
		return "", fmt.Errorf("%w: VALIDATION_IMAGE not configured (set it to the matching continuo-python-runtime-<engine> image) for %s",
			events.ErrPermanent, purpose)
	}
	return image, nil
}

// s3SidecarImage names continuo's s3-sidecar image, which runs continuo's own
// steps of a release check leg's pod: the overlay, the compile extras script,
// the parse checks and the compiled code archive. S3_SIDECAR_IMAGE names it
// verbatim; otherwise it is s3-sidecar:latest, under the registry prefix
// DOCKERHUB_USERNAME names when set.
func s3SidecarImage() string {
	img := os.Getenv("S3_SIDECAR_IMAGE")
	if img == "" {
		img = "s3-sidecar:latest"
		if user := os.Getenv("DOCKERHUB_USERNAME"); user != "" {
			img = user + "/" + img
		}
	}
	return img
}

// sharedScratch is the "shared" scratch folder, mounted at sharedDir: the
// hand-off point between the containers of a compile or seed-build pod (a
// fix's overlay, the compile extras script and its output, the compiled code
// archive).
const (
	sharedScratch = "shared"
	sharedDir     = "/shared"
)

// sharedMount mounts the shared scratch folder at /shared.
func sharedMount() recipe.Mount { return recipe.Mount{Scratch: sharedScratch, Path: sharedDir} }

// overlayWorkDir is where a team-image container running continuo-dbt stages
// a writable copy of the team project and runs dbt from.
const overlayWorkDir = "/work"

// workdirScratch is the name of the workdir scratch folder serving one
// container. Each staging container gets its own, because they run one after
// another against the same project and a shared folder would hand one
// container's dbt output (a written target/) to the next one as if the image
// had shipped it.
func workdirScratch(container string) string { return "workdir-" + container }

// workdirMount mounts a container's workdir scratch folder at /work.
func workdirMount(container string) recipe.Mount {
	return recipe.Mount{Scratch: workdirScratch(container), Path: overlayWorkDir}
}

// mountsScratch reports whether c mounts the scratch folder named scratch.
func mountsScratch(c recipe.Container, scratch string) bool {
	for _, m := range c.Mounts {
		if m.Scratch == scratch {
			return true
		}
	}
	return false
}
