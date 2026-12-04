package k8s

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/pkg/parsecache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	psaapi "k8s.io/pod-security-admission/api"
	"k8s.io/pod-security-admission/policy"
)

// testJobServiceAccount is the Job ServiceAccount jobPodSpecKinds names.
const testJobServiceAccount = "continuo-job"

// continuoImages are the images of continuo's own that jobPodSpecKinds' pods
// run: the validation runtime, the s3-sidecar and continuo-dbt.
func continuoImages() []string {
	return []string{os.Getenv("VALIDATION_IMAGE"), s3SidecarImage(), os.Getenv("CONTINUO_DBT_IMAGE")}
}

// allContainers returns every container of spec, init containers first.
func allContainers(spec corev1.PodSpec) []corev1.Container {
	return slices.Concat(spec.InitContainers, spec.Containers)
}

// No Job pod holds a Kubernetes token: every one runs under the Job
// ServiceAccount, which has no permissions, with the token not mounted, and no
// volume projects one.
func TestEveryJobPodRunsUnderTheJobServiceAccountWithNoKubernetesToken(t *testing.T) {
	for kind, spec := range jobPodSpecKinds(t) {
		assert.Equal(t, testJobServiceAccount, spec.ServiceAccountName, kind)
		if assert.NotNil(t, spec.AutomountServiceAccountToken, kind) {
			assert.False(t, *spec.AutomountServiceAccountToken, "%s mounts the ServiceAccount token", kind)
		}
		for _, v := range spec.Volumes {
			if v.Projected == nil {
				continue
			}
			for _, source := range v.Projected.Sources {
				assert.Nil(t, source.ServiceAccountToken, "%s: volume %s projects a ServiceAccount token", kind, v.Name)
			}
		}
	}
}

// Every Job pod meets Kubernetes' Restricted Pod Security Standard, as
// Kubernetes' own Pod Security admission judges it.
func TestEveryJobPodMeetsTheRestrictedPodSecurityStandard(t *testing.T) {
	evaluator, err := policy.NewEvaluator(policy.DefaultChecks(), nil)
	require.NoError(t, err)
	restricted := psaapi.LevelVersion{Level: psaapi.LevelRestricted, Version: psaapi.LatestVersion()}
	for kind, spec := range jobPodSpecKinds(t) {
		result := policy.AggregateCheckResults(evaluator.EvaluatePod(restricted, &metav1.ObjectMeta{}, &spec))
		assert.True(t, result.Allowed, "%s breaks the Restricted standard: %s: %s", kind, result.ForbiddenReason(), result.ForbiddenDetail())
	}
}

// Every container of every Job pod carries the Restricted settings itself, so
// a pod-level setting is never what keeps a container in line: all
// capabilities dropped, no privilege escalation, the RuntimeDefault seccomp
// profile and a user that is not root. None sets its working folder, so each
// starts in the one its image names.
func TestEveryJobContainerCarriesTheRestrictedSettings(t *testing.T) {
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range allContainers(spec) {
			what := kind + ": container " + c.Name
			sc := c.SecurityContext
			require.NotNil(t, sc, what)
			if assert.NotNil(t, sc.Capabilities, what) {
				assert.Equal(t, []corev1.Capability{"ALL"}, sc.Capabilities.Drop, what)
				assert.Empty(t, sc.Capabilities.Add, what)
			}
			if assert.NotNil(t, sc.AllowPrivilegeEscalation, what) {
				assert.False(t, *sc.AllowPrivilegeEscalation, what)
			}
			if assert.NotNil(t, sc.SeccompProfile, what) {
				assert.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, sc.SeccompProfile.Type, what)
			}
			if assert.NotNil(t, sc.RunAsNonRoot, what) {
				assert.True(t, *sc.RunAsNonRoot, what)
			}
			assert.Nil(t, sc.Privileged, what)
			assert.Empty(t, c.WorkingDir, "%s sets its working folder", what)
		}
	}
}

// The nonroot profile: every container of one of continuo's own images runs as
// user 65532 with a read-only root filesystem.
func TestContinuoImagesRunTheNonrootProfile(t *testing.T) {
	checked := 0
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range allContainers(spec) {
			if !slices.Contains(continuoImages(), c.Image) {
				continue
			}
			checked++
			what := kind + ": container " + c.Name
			if assert.NotNil(t, c.SecurityContext.RunAsUser, what) {
				assert.Equal(t, int64(65532), *c.SecurityContext.RunAsUser, what)
			}
			if assert.NotNil(t, c.SecurityContext.ReadOnlyRootFilesystem, what) {
				assert.True(t, *c.SecurityContext.ReadOnlyRootFilesystem, what)
			}
		}
	}
	require.NotZero(t, checked)
}

// The base profile: a team image runs as the user it names, never one
// continuo forces, with a read-only root filesystem, since every place it
// writes has a scratch folder; only a Python node's container keeps a writable
// one, because its code writes where it chooses.
func TestTeamImagesRunTheBaseProfile(t *testing.T) {
	checked := map[bool]int{}
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range allContainers(spec) {
			if slices.Contains(continuoImages(), c.Image) {
				continue
			}
			what := kind + ": container " + c.Name
			assert.Nil(t, c.SecurityContext.RunAsUser, "%s forces a user on a team image", what)
			assert.Nil(t, c.SecurityContext.RunAsGroup, "%s forces a group on a team image", what)
			readOnly := c.SecurityContext.ReadOnlyRootFilesystem != nil && *c.SecurityContext.ReadOnlyRootFilesystem
			assert.Equal(t, c.Name != pythonJobContainer, readOnly, "%s: read-only root filesystem", what)
			checked[readOnly]++
		}
	}
	require.NotZero(t, checked[true])
	require.NotZero(t, checked[false])
}

// Every team-image container that runs dbt has a scratch folder for each
// place dbt writes: its target path (DBT_TARGET_PATH) and its log path
// (DBT_LOG_PATH) lie in an emptyDir the container mounts writable, so it runs
// on a read-only root filesystem whatever its image or project sets.
func TestEveryDbtContainerWritesOnlyIntoScratchFolders(t *testing.T) {
	checked := 0
	for kind, spec := range jobPodSpecKinds(t) {
		emptyDirs := map[string]bool{}
		for _, v := range spec.Volumes {
			emptyDirs[v.Name] = v.EmptyDir != nil
		}
		for _, c := range allContainers(spec) {
			if slices.Contains(continuoImages(), c.Image) || c.Name == pythonJobContainer || c.Name == "compile-extras" {
				continue
			}
			checked++
			for _, name := range []string{"DBT_TARGET_PATH", "DBT_LOG_PATH"} {
				what := kind + ": container " + c.Name + ": " + name
				e, ok := envVarByName(c, name)
				if !assert.True(t, ok, "%s is not set", what) {
					continue
				}
				assert.True(t, inWritableEmptyDir(c, emptyDirs, e.Value), "%s=%s is not in a writable emptyDir the container mounts", what, e.Value)
			}
		}
	}
	require.NotZero(t, checked)
}

// The compile extras script writes only into the shared folder.
func TestTheCompileExtrasWriteOnlyIntoTheSharedFolder(t *testing.T) {
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range allContainers(spec) {
			if c.Name != "compile-extras" {
				continue
			}
			out := c.Command[slices.Index(c.Command, "--out")+1]
			emptyDirs := map[string]bool{}
			for _, v := range spec.Volumes {
				emptyDirs[v.Name] = v.EmptyDir != nil
			}
			assert.True(t, inWritableEmptyDir(c, emptyDirs, out), "%s: compile-extras writes %s outside a writable emptyDir", kind, out)
		}
	}
}

// inWritableEmptyDir reports whether file lies in a folder of c mounted
// writable from an emptyDir volume (emptyDirs names each volume of the pod and
// whether it is one).
func inWritableEmptyDir(c corev1.Container, emptyDirs map[string]bool, file string) bool {
	for _, m := range c.VolumeMounts {
		if m.ReadOnly || !emptyDirs[m.Name] {
			continue
		}
		if file == m.MountPath || strings.HasPrefix(file, strings.TrimSuffix(m.MountPath, "/")+"/") {
			return true
		}
	}
	return false
}

// adapterSource parses every non-test Go file of this package.
func adapterSource(t *testing.T) (*token.FileSet, map[string]*ast.File) {
	t.Helper()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	parsed := map[string]*ast.File{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err, name)
		parsed[name] = f
	}
	require.NotEmpty(t, parsed)
	return fset, parsed
}

// corev1Literals returns, for each composite literal of corev1.<typeName> in
// the adapter's code that sets a field, where it is and the function that
// holds it. An empty literal is the zero value a builder returns beside an
// error, which builds nothing.
func corev1Literals(t *testing.T, typeName string) map[string]string {
	t.Helper()
	fset, files := adapterSource(t)
	found := map[string]string{}
	for _, f := range files {
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				lit, ok := n.(*ast.CompositeLit)
				if !ok {
					return true
				}
				sel, ok := lit.Type.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != typeName || len(lit.Elts) == 0 {
					return true
				}
				if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "corev1" {
					found[fset.Position(lit.Pos()).String()] = fn.Name.Name
				}
				return true
			})
		}
	}
	return found
}

// Every pod spec of the adapter comes from jobPodSpec, so a Job kind added
// later gets the Job ServiceAccount, no token and the pod's Restricted
// settings without asking for them.
func TestEveryPodSpecComesFromJobPodSpec(t *testing.T) {
	literals := corev1Literals(t, "PodSpec")
	require.NotEmpty(t, literals)
	for at, fn := range literals {
		assert.Equal(t, "jobPodSpec", fn, "%s builds a corev1.PodSpec outside jobPodSpec", at)
	}
}

// Every container security context of the adapter comes from
// restrictedSecurityContext, through the nonroot or base profile.
func TestEveryContainerSecurityContextComesFromTheRestrictedSettings(t *testing.T) {
	literals := corev1Literals(t, "SecurityContext")
	require.NotEmpty(t, literals)
	for at, fn := range literals {
		assert.Equal(t, "restrictedSecurityContext", fn, "%s builds a corev1.SecurityContext outside restrictedSecurityContext", at)
	}
}

// No code of the adapter sets a container's working folder: each container
// starts in the folder its image names.
func TestTheAdapterNeverSetsAWorkingFolder(t *testing.T) {
	fset, files := adapterSource(t)
	for _, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.KeyValueExpr:
				if key, ok := n.Key.(*ast.Ident); ok && key.Name == "WorkingDir" {
					t.Errorf("%s sets WorkingDir", fset.Position(n.Pos()))
				}
			case *ast.SelectorExpr:
				if n.Sel.Name == "WorkingDir" {
					t.Errorf("%s names WorkingDir", fset.Position(n.Pos()))
				}
			}
			return true
		})
	}
}

// No container names an environment variable twice, so the value a container
// runs with is the one the adapter meant: a later step that moves dbt's target
// path into continuo-dbt's copy replaces the scratch folder's, never adds a
// second DBT_TARGET_PATH.
func TestNoJobContainerNamesAnEnvironmentVariableTwice(t *testing.T) {
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range allContainers(spec) {
			seen := map[string]bool{}
			for _, e := range c.Env {
				assert.False(t, seen[e.Name], "%s: container %s names %s twice", kind, c.Name, e.Name)
				seen[e.Name] = true
			}
		}
	}
}

// Every container with a read-only root filesystem, of continuo's images or a
// team's, gets a /tmp of its own, an emptyDir no other container mounts, so a
// library that writes a temporary file (an adapter, Python's tempfile) works,
// and no container hands another one a file through it.
func TestEveryReadOnlyContainerHasATmpOfItsOwn(t *testing.T) {
	checked := 0
	for kind, spec := range jobPodSpecKinds(t) {
		emptyDirs := map[string]bool{}
		for _, v := range spec.Volumes {
			emptyDirs[v.Name] = v.EmptyDir != nil
		}
		mountedBy := map[string][]string{}
		for _, c := range allContainers(spec) {
			for _, m := range c.VolumeMounts {
				mountedBy[m.Name] = append(mountedBy[m.Name], c.Name)
			}
		}
		for _, c := range allContainers(spec) {
			readOnly := c.SecurityContext.ReadOnlyRootFilesystem != nil && *c.SecurityContext.ReadOnlyRootFilesystem
			if !readOnly {
				continue
			}
			checked++
			what := kind + ": container " + c.Name
			var tmp []corev1.VolumeMount
			for _, m := range c.VolumeMounts {
				if m.MountPath == "/tmp" {
					tmp = append(tmp, m)
				}
			}
			if !assert.Len(t, tmp, 1, "%s mounts no /tmp", what) {
				continue
			}
			assert.False(t, tmp[0].ReadOnly, what)
			assert.True(t, emptyDirs[tmp[0].Name], "%s: /tmp is not an emptyDir", what)
			assert.Equal(t, []string{c.Name}, mountedBy[tmp[0].Name], "%s shares its /tmp", what)
		}
	}
	require.NotZero(t, checked)
}

// Every volume of every Job pod has a name Kubernetes accepts (a DNS-1123
// label of at most 63 characters), so a volume named after its container, a
// container's /tmp or workdir, never makes the API server refuse the Job.
func TestEveryJobVolumeNameIsAKubernetesName(t *testing.T) {
	for kind, spec := range jobPodSpecKinds(t) {
		for _, v := range spec.Volumes {
			assert.Empty(t, validation.IsDNS1123Label(v.Name), "%s: volume %q", kind, v.Name)
		}
	}
}

// A dbt-commands file whose compile.manifest_path sits in a folder the dbt
// container of a run or seed-build pod already mounts, or at the root, is
// refused at boot (commandcfg.ReservedTargetDirs): that pod mounts the target
// folder at the manifest's directory, and Kubernetes refuses a pod that mounts
// two volumes at one path.
func TestEveryFolderTheDbtContainerMountsIsRefusedAsAManifestDirectory(t *testing.T) {
	assert.True(t, commandcfg.ReservedTargetDirs["/"], "the root")
	checked := 0
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range allContainers(spec) {
			if !mountsVolume(c, parseCacheVolume) || c.Name == parsecache.ContainerName {
				continue
			}
			checked++
			for _, m := range c.VolumeMounts {
				if m.Name != parseCacheVolume {
					assert.True(t, commandcfg.ReservedTargetDirs[m.MountPath],
						"%s: container %s mounts %s, which manifest_path's directory may then be", kind, c.Name, m.MountPath)
				}
			}
		}
	}
	require.NotZero(t, checked)
}
