package recipes

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
)

// TestMain defaults VALIDATION_IMAGE and VALIDATION_WAREHOUSE_SECRET for the
// whole package: the validation image and the warehouse Secret are both
// required (the engine image is the SRE's choice, the warehouse Secret is
// operator-owned), so success-path tests need not set them individually.
// Tests of a missing image or Secret override them with t.Setenv. It also
// makes programDir, the folder builtProgram builds continuo-dbt into, and
// removes it once the tests end.
func TestMain(m *testing.M) {
	os.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0")
	os.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	dir, err := os.MkdirTemp("", "continuo-dbt-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	programDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// testBuilder is a Builder with the built-in dbt commands, a start timeout of
// 15 minutes and a leg timeout of 30.
func testBuilder() *Builder {
	return New(commandcfg.Defaults(), 15*time.Minute, 30*time.Minute)
}

// The recipes the builders lay out, for the tests that read only the pod
// part of a recipe: dbtTaskPod's, pythonTaskPod's, validationPod's,
// seedBuildPod's and compilePod's.
func dbtTaskRecipe(params taskParams, command []string, partialParsePath string) (recipe.Recipe, error) {
	p, err := dbtTaskPod(params, command, partialParsePath)
	return p.recipe(), err
}

func pythonTaskRecipe(params taskParams) (recipe.Recipe, error) {
	p, err := pythonTaskPod(params)
	return p.recipe(), err
}

func validationRecipe(p legParams) (recipe.Recipe, error) {
	plan, err := validationPod(p)
	return plan.pod.recipe(), err
}

func seedBuildRecipe(p legParams, command []string, partialParsePath string) (recipe.Recipe, error) {
	plan, err := seedBuildPod(p, command, partialParsePath)
	return plan.pod.recipe(), err
}

func compileRecipe(p legParams, compileArgv, parseArgv []string) (recipe.Recipe, error) {
	plan, err := compilePod(p, compileArgv, parseArgv)
	return plan.pod.recipe(), err
}

// initsOf returns the init containers of r, in the order they run.
func initsOf(r recipe.Recipe) []recipe.Container {
	var out []recipe.Container
	for _, c := range r.Containers {
		if c.Init {
			out = append(out, c)
		}
	}
	return out
}

func containerNames(cs []recipe.Container) []string {
	names := make([]string, len(cs))
	for i, c := range cs {
		names[i] = c.Name
	}
	return names
}

func containerNamed(t *testing.T, r recipe.Recipe, name string) recipe.Container {
	t.Helper()
	for _, c := range r.Containers {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no container %s in %v", name, containerNames(r.Containers))
	return recipe.Container{}
}

// isTmpScratch reports whether scratch is the /tmp of one container
// (withTmps). The layout tests leave these out of the scratch folders and
// mounts they list, since TestEveryReadOnlyContainerHasATmpOfItsOwn holds
// every container to its own.
func isTmpScratch(scratch string) bool { return strings.HasPrefix(scratch, "tmp-") }

// scratchNames lists r's scratch folders, leaving out each container's /tmp.
func scratchNames(r recipe.Recipe) []string {
	names := []string{}
	for _, s := range r.Scratch {
		if !isTmpScratch(s) {
			names = append(names, s)
		}
	}
	return names
}

// mountsOf lists c's mounts as "<scratch> <path>", with " ro" for a read-only
// one, leaving out its /tmp.
func mountsOf(c recipe.Container) []string {
	out := []string{}
	for _, m := range c.Mounts {
		if isTmpScratch(m.Scratch) {
			continue
		}
		mount := m.Scratch + " " + m.Path
		if m.ReadOnly {
			mount += " ro"
		}
		out = append(out, mount)
	}
	return out
}

// mountAt returns c's mount at path.
func mountAt(c recipe.Container, path string) (recipe.Mount, bool) {
	for _, m := range c.Mounts {
		if m.Path == path {
			return m, true
		}
	}
	return recipe.Mount{}, false
}

// envOf returns the plain value of the named environment variable of c, ""
// when c sets none.
func envOf(c recipe.Container, name string) string {
	for _, e := range c.Env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// envMap flattens a container's plain environment into a name->value map,
// for tests that assert the presence or absence of several names at once.
func envMap(env []recipe.EnvVar) map[string]string {
	m := make(map[string]string, len(env))
	for _, e := range env {
		m[e.Name] = e.Value
	}
	return m
}

// secretKeyFor returns the secret key of c that becomes its environment
// variable env.
func secretKeyFor(c recipe.Container, env string) (recipe.SecretKey, bool) {
	for _, k := range c.SecretKeys {
		if k.Env == env {
			return k, true
		}
	}
	return recipe.SecretKey{}, false
}

// setsEnv reports whether c sets the environment variable name, as a plain
// value or from a Secret's key.
func setsEnv(c recipe.Container, name string) bool {
	_, fromSecret := secretKeyFor(c, name)
	return fromSecret || slices.ContainsFunc(c.Env, func(e recipe.EnvVar) bool { return e.Name == name })
}

// Kubernetes' rules for the names a Job carries: a label value (at most 63
// characters, empty or starting and ending with a letter or a digit, with
// '-', '_' and '.' between), a label key's name part (the same, not empty),
// the DNS subdomain a label key's prefix is, and the DNS-1123 label a Job's
// and a volume's name are (at most 63 lowercase letters, digits and '-',
// starting and ending with a letter or a digit).
var (
	labelValueForm    = regexp.MustCompile(`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`)
	labelNameForm     = regexp.MustCompile(`^([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]$`)
	dnsSubdomainForm  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	dns1123LabelForm  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	maxDNSSubdomain   = 253
	maxKubernetesName = 63
)

// isLabelValue reports whether Kubernetes accepts v as a label's value.
func isLabelValue(v string) bool {
	return len(v) <= maxLabelValue && labelValueForm.MatchString(v)
}

// isLabelKey reports whether Kubernetes accepts k as a label's key: a name,
// after an optional DNS subdomain prefix and '/'.
func isLabelKey(k string) bool {
	name := k
	if prefix, rest, ok := strings.Cut(k, "/"); ok {
		if prefix == "" || len(prefix) > maxDNSSubdomain || !dnsSubdomainForm.MatchString(prefix) {
			return false
		}
		name = rest
	}
	return len(name) <= maxKubernetesName && labelNameForm.MatchString(name)
}

// isDNS1123Label reports whether Kubernetes accepts s as a Job's or a
// volume's name.
func isDNS1123Label(s string) bool {
	return len(s) <= maxKubernetesName && dns1123LabelForm.MatchString(s)
}

// assertLabelsAreKubernetesLabels fails for each label whose key or value
// Kubernetes refuses.
func assertLabelsAreKubernetesLabels(t *testing.T, labels map[string]string, what string) {
	t.Helper()
	for k, v := range labels {
		assert.True(t, isLabelKey(k), "%s: label key %q", what, k)
		assert.True(t, isLabelValue(v), "%s: label %s=%q", what, k, v)
	}
}

// The label checks hold Kubernetes' rules, so a label they accept is one the
// API server accepts.
func TestTheLabelChecksFollowKubernetesRules(t *testing.T) {
	for _, v := range []string{"", "a", "dbt-job", "rel-669e6eb5", "sales.analytics.fct_orders", "A_1.b-2", strings.Repeat("a", 63)} {
		assert.True(t, isLabelValue(v), "%q", v)
	}
	for _, v := range []string{"_candidate", "x-", ".x", "a b", "a/b", strings.Repeat("a", 64)} {
		assert.False(t, isLabelValue(v), "%q", v)
	}
	for _, k := range []string{"app", "task-id", "table_name", "continuo.dev/worker", "a.b/c_d"} {
		assert.True(t, isLabelKey(k), "%q", k)
	}
	for _, k := range []string{"", "-app", "app-", "/app", "Continuo.dev/worker", "a/b/c", strings.Repeat("a", 64)} {
		assert.False(t, isLabelKey(k), "%q", k)
	}
	for _, s := range []string{"a", "tmp-dbt-job", "workdir-parse-candidate-rehearsal", strings.Repeat("a", 63)} {
		assert.True(t, isDNS1123Label(s), "%q", s)
	}
	for _, s := range []string{"", "Tmp", "tmp_dbt", "-a", "a-", "a.b", strings.Repeat("a", 64)} {
		assert.False(t, isDNS1123Label(s), "%q", s)
	}
}
