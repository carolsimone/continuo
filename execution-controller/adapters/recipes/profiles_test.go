package recipes

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// continuoImages are the images of continuo's own that recipeKinds' recipes
// run: the validation runtime, the s3-sidecar and continuo-dbt.
func continuoImages() []string {
	return []string{os.Getenv("VALIDATION_IMAGE"), s3SidecarImage(), os.Getenv("CONTINUO_DBT_IMAGE")}
}

// The nonroot profile: every container of one of continuo's own images runs
// as user 65532 with a read-only root filesystem.
func TestContinuoImagesRunTheNonrootProfile(t *testing.T) {
	checked := 0
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			if !slices.Contains(continuoImages(), c.Image) {
				continue
			}
			checked++
			assert.Equal(t, recipe.ProfileNonroot, c.Profile, "%s: container %s", kind, c.Name)
		}
	}
	require.NotZero(t, checked)
}

// The base profile: a team image runs as the user it names, never one
// continuo forces, with a read-only root filesystem, since every place it
// writes has a scratch folder; only a Python node's container keeps a writable
// one, because its code writes where it chooses.
func TestTeamImagesRunTheBaseProfile(t *testing.T) {
	checked := map[recipe.Profile]int{}
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			if slices.Contains(continuoImages(), c.Image) {
				continue
			}
			want := recipe.ProfileBase
			if c.Name == pythonJobContainer {
				want = recipe.ProfileBaseWritableRoot
			}
			assert.Equal(t, want, c.Profile, "%s: container %s", kind, c.Name)
			checked[c.Profile]++
		}
	}
	require.NotZero(t, checked[recipe.ProfileBase])
	require.NotZero(t, checked[recipe.ProfileBaseWritableRoot])
}

// Every team-image container that runs dbt has a scratch folder for each
// place dbt writes: its target path (DBT_TARGET_PATH) and its log path
// (DBT_LOG_PATH) lie in a scratch folder the container mounts writable, so it
// runs on a read-only root filesystem whatever its image or project sets.
func TestEveryDbtContainerWritesOnlyIntoScratchFolders(t *testing.T) {
	checked := 0
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			if slices.Contains(continuoImages(), c.Image) || c.Name == pythonJobContainer || c.Name == "compile-extras" {
				continue
			}
			checked++
			for _, name := range []string{"DBT_TARGET_PATH", "DBT_LOG_PATH"} {
				what := kind + ": container " + c.Name + ": " + name
				if !assert.True(t, setsEnv(c, name), "%s is not set", what) {
					continue
				}
				value := envOf(c, name)
				assert.True(t, inWritableScratch(c, r.Scratch, value), "%s=%s is not in a writable scratch folder the container mounts", what, value)
			}
		}
	}
	require.NotZero(t, checked)
}

// The compile extras script writes only into the shared folder.
func TestTheCompileExtrasWriteOnlyIntoTheSharedFolder(t *testing.T) {
	checked := 0
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			if c.Name != "compile-extras" {
				continue
			}
			checked++
			out := c.Command[slices.Index(c.Command, "--out")+1]
			assert.True(t, inWritableScratch(c, r.Scratch, out), "%s: compile-extras writes %s outside a writable scratch folder", kind, out)
		}
	}
	require.NotZero(t, checked)
}

// inWritableScratch reports whether file lies in a folder of c mounted
// writable from one of the recipe's scratch folders (scratch).
func inWritableScratch(c recipe.Container, scratch []string, file string) bool {
	for _, m := range c.Mounts {
		if m.ReadOnly || !slices.Contains(scratch, m.Scratch) {
			continue
		}
		if file == m.Path || strings.HasPrefix(file, strings.TrimSuffix(m.Path, "/")+"/") {
			return true
		}
	}
	return false
}

// No container names an environment variable twice, so the value a container
// runs with is the one the builder meant: a later step that moves dbt's target
// path into continuo-dbt's copy replaces the scratch folder's, never adds a
// second DBT_TARGET_PATH.
func TestNoContainerNamesAnEnvironmentVariableTwice(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			seen := map[string]bool{}
			for _, e := range c.Env {
				assert.False(t, seen[e.Name], "%s: container %s names %s twice", kind, c.Name, e.Name)
				seen[e.Name] = true
			}
			for _, k := range c.SecretKeys {
				assert.False(t, seen[k.Env], "%s: container %s names %s twice", kind, c.Name, k.Env)
				seen[k.Env] = true
			}
		}
	}
}

// Every container with a read-only root filesystem, of continuo's images or a
// team's, gets a /tmp of its own, a scratch folder no other container mounts,
// so a library that writes a temporary file (an adapter, Python's tempfile)
// works, and no container hands another one a file through it.
func TestEveryReadOnlyContainerHasATmpOfItsOwn(t *testing.T) {
	checked := 0
	for kind, r := range recipeKinds(t) {
		mountedBy := map[string][]string{}
		for _, c := range r.Containers {
			for _, m := range c.Mounts {
				mountedBy[m.Scratch] = append(mountedBy[m.Scratch], c.Name)
			}
		}
		for _, c := range r.Containers {
			if !readOnlyRoot(c.Profile) {
				continue
			}
			checked++
			what := kind + ": container " + c.Name
			var tmp []recipe.Mount
			for _, m := range c.Mounts {
				if m.Path == tmpDir {
					tmp = append(tmp, m)
				}
			}
			if !assert.Len(t, tmp, 1, "%s mounts no /tmp", what) {
				continue
			}
			assert.False(t, tmp[0].ReadOnly, what)
			assert.Contains(t, r.Scratch, tmp[0].Scratch, "%s: /tmp is not a scratch folder", what)
			assert.Equal(t, []string{c.Name}, mountedBy[tmp[0].Scratch], "%s shares its /tmp", what)
		}
	}
	require.NotZero(t, checked)
}

// Every scratch folder of every recipe has a name Kubernetes accepts for the
// volume the worker makes of it (a DNS-1123 label of at most 63 characters),
// so a folder named after its container, a container's /tmp or workdir, never
// makes the API server refuse the Job.
func TestEveryScratchFolderNameIsAKubernetesName(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		for _, s := range r.Scratch {
			assert.True(t, isDNS1123Label(s), "%s: scratch folder %q", kind, s)
		}
	}
}

// A dbt-commands file whose compile.manifest_path sits in a folder the dbt
// container of a task or seed-build pod already mounts, or at the root, is
// refused at boot (commandcfg.ReservedTargetDirs): that pod mounts the target
// folder at the manifest's directory, and Kubernetes refuses a pod that mounts
// two volumes at one path.
func TestEveryFolderTheDbtContainerMountsIsRefusedAsAManifestDirectory(t *testing.T) {
	assert.True(t, commandcfg.ReservedTargetDirs["/"], "the root")
	checked := 0
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			if !mountsScratch(c, parseCacheScratch) {
				continue
			}
			checked++
			for _, m := range c.Mounts {
				if m.Scratch != parseCacheScratch {
					assert.True(t, commandcfg.ReservedTargetDirs[m.Path],
						"%s: container %s mounts %s, which manifest_path's directory may then be", kind, c.Name, m.Path)
				}
			}
		}
	}
	require.NotZero(t, checked)
}
