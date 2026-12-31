package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8spolicy"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// repositoryRoot is the root of the repository, seen from this package.
var repositoryRoot = filepath.Join("..", "..")

// startingCommands reads the commands of the chart's starting policy file
// (deploy/continuo/files/worker-policy.yaml): for each role, the words each
// command starts with.
func startingCommands(t *testing.T) map[string][][]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repositoryRoot, "deploy", "continuo", "files", "worker-policy.yaml")) //nolint:gosec // G304: a fixed file of the repository
	require.NoError(t, err)
	var file struct {
		Roles map[string][][]string `yaml:"roles"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Roles)
	return file.Roles
}

// startingFile is the chart's starting policy file as the chart renders it
// for the repositories repos: each role goes to every one of them, with the
// role's starting commands (continuo.worker.policy in the library chart
// continuo-lib's _worker.tpl).
func startingFile(t *testing.T, repos ...string) policy.File {
	t.Helper()
	roles := map[string][]policy.Entry{}
	for role, commands := range startingCommands(t) {
		for _, repo := range repos {
			roles[role] = append(roles[role], policy.Entry{Image: repo, Commands: commands})
		}
	}
	f, err := policy.New(roles)
	require.NoError(t, err, "the chart's starting policy file does not read")
	return f
}

// Every role of the chart's starting file is a secret role the worker
// knows, and every secret role has commands there, so no role continuo's
// recipes name is left out of a default install.
func TestTheStartingPolicyFileNamesEverySecretRole(t *testing.T) {
	var named []string
	for role := range startingCommands(t) {
		named = append(named, role)
	}
	var roles []string
	for _, role := range pkgmodel.SecretRoles() {
		roles = append(roles, string(role))
	}
	slices.Sort(named)
	slices.Sort(roles)
	assert.Equal(t, roles, named)
}

// Every golden recipe of pkg/recipe/testdata, one of each kind of attempt
// execution-controller writes, passes the chart's starting policy file, for
// the repositories its images lie in: continuo's own, the team image prefix
// acme and the registry of the Python project's images. A recipe that starts
// to run a command the starting file does not list fails here until
// deploy/continuo/files/worker-policy.yaml lists it and the CHANGELOG says so.
func TestEveryGoldenRecipePassesTheStartingPolicyFile(t *testing.T) {
	f := startingFile(t, "ghcr.io/carolsimone", "acme", "registry.acme.com")
	paths, err := filepath.Glob(filepath.Join(repositoryRoot, "pkg", "recipe", "testdata", "*.recipe.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		raw, err := os.ReadFile(path) //nolint:gosec // G304: one of the golden files execution-controller's tests write.
		require.NoError(t, err)
		r, err := recipe.Decode(raw)
		require.NoError(t, err)
		refusal, refused := rules.Rules{ContinuoDbt: continuoDbtOf(r)}.Policy(r, f)
		assert.False(t, refused, "%s: %s", filepath.Base(path), refusal.Sentence())
	}
}

// continuoDbtOf is the image of r's mask-setup step, which copies mask and
// continuo-dbt into the pod, the image the chart names CONTINUO_DBT_IMAGE, or
// "" when r has none.
func continuoDbtOf(r recipe.Recipe) string {
	for _, c := range r.Containers {
		if c.Name == recipe.MaskSetupContainer {
			return c.Image
		}
	}
	return ""
}

// dbtCommands are the commands of a dbt-commands file, block by block (the
// default and each project's), each with the role it runs with: every op
// with the project's own login, and compile, parse, seed_build, run and
// snapshot also with its verify login, which a fix's release check runs them
// with.
func dbtCommands(t *testing.T, path string) map[pkgmodel.SecretRole][][]string {
	t.Helper()
	raw, err := os.ReadFile(path) //nolint:gosec // G304: a fixed file of the repository
	require.NoError(t, err)
	type block struct {
		Ops     map[string]any `yaml:",inline"`
		Compile struct {
			Command []string `yaml:"command"`
		} `yaml:"compile"`
	}
	var file struct {
		Default  block            `yaml:"default"`
		Projects map[string]block `yaml:"projects"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &file))
	out := map[pkgmodel.SecretRole][][]string{}
	add := func(b block) {
		out[pkgmodel.SecretRoleWarehouse] = append(out[pkgmodel.SecretRoleWarehouse], b.Compile.Command)
		out[pkgmodel.SecretRoleWarehouseVerify] = append(out[pkgmodel.SecretRoleWarehouseVerify], b.Compile.Command)
		for op, v := range b.Ops {
			if op == "compile" {
				continue
			}
			var command []string
			for _, w := range v.([]any) {
				command = append(command, strings.ReplaceAll(w.(string), "{{ node }}", "fct_orders"))
			}
			out[pkgmodel.SecretRoleWarehouse] = append(out[pkgmodel.SecretRoleWarehouse], command)
			if slices.Contains([]string{"parse", "seed_build", "run", "snapshot"}, op) {
				out[pkgmodel.SecretRoleWarehouseVerify] = append(out[pkgmodel.SecretRoleWarehouseVerify], command)
			}
		}
	}
	add(file.Default)
	for _, b := range file.Projects {
		add(b)
	}
	require.NotEmpty(t, out[pkgmodel.SecretRoleWarehouse])
	return out
}

// teamImage is an image of a dbt project under the team image prefix acme.
const teamImage = "acme/sales@sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1"

// Every command of the chart's dbt-commands file passes the chart's starting
// policy file, with the role it runs with, in a team image: a command the
// file adds fails here until the starting file lists it.
func TestEveryCommandOfTheChartsDbtCommandsFilePassesTheStartingPolicyFile(t *testing.T) {
	f := startingFile(t, "ghcr.io/carolsimone", "acme")
	for role, commands := range dbtCommands(t, filepath.Join(repositoryRoot, "deploy", "continuo", "files", "dbt-commands.yaml")) {
		for _, command := range commands {
			assert.Equal(t, policy.Allowed, f.Allows(role, teamImage, command), "%s: %q", role, command)
		}
	}
}

// leadingWords are the words a command starts with: those before its first
// option or the first word that names its node.
func leadingWords(command []string) []string {
	for i, w := range command {
		if strings.HasPrefix(w, "-") || w == "fct_orders" {
			return command[:i]
		}
	}
	return command
}

// The e2e suite's policy file (tests/e2e/k8s/worker-policy.yaml) is the
// chart's starting file rendered for e2e's registry, localhost:5001, plus the
// commands of e2e's own dbt-commands file (config/dbt-commands.yaml, whose
// service-1 runs customname-dbt), as an install with its own dbt-commands file
// lists them: one entry of localhost:5001 per role, with no other command.
func TestTheE2EPolicyFileIsTheStartingFilePlusE2EsDbtCommands(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repositoryRoot, "tests", "e2e", "k8s", "worker-policy.yaml")) //nolint:gosec // G304: a fixed file of the repository
	require.NoError(t, err)
	var cm struct {
		Kind     string `yaml:"kind"`
		Metadata struct{ Name string }
		Data     map[string]string `yaml:"data"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &cm))
	require.Equal(t, "ConfigMap", cm.Kind)
	data := cm.Data[k8spolicy.Key]
	_, err = k8spolicy.Parse([]byte(data))
	require.NoError(t, err, "e2e's policy file does not read")
	var file struct {
		Roles map[string][]policy.Entry `yaml:"roles"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(data), &file))

	want := startingCommands(t)
	for role, commands := range dbtCommands(t, filepath.Join(repositoryRoot, "config", "dbt-commands.yaml")) {
		for _, command := range commands {
			words := leadingWords(command)
			if !slices.ContainsFunc(want[string(role)], func(c []string) bool { return slices.Equal(c, words) }) {
				want[string(role)] = append(want[string(role)], words)
			}
		}
	}
	require.Len(t, file.Roles, len(want), "e2e's file names other roles than the starting file")
	for role, commands := range want {
		entries := file.Roles[role]
		require.Len(t, entries, 1, role)
		assert.Equal(t, "localhost:5001", entries[0].Image, role)
		assert.ElementsMatch(t, commands, entries[0].Commands, role)
	}
}

// The chart's schema of worker.policy accepts exactly the roles of the
// secret_role vocabulary, and an image by the pattern of
// worker.recipes.allowedImages, which a test holds to the worker's own check
// of a repository: a file the chart accepts is one the worker reads.
func TestTheChartsPolicySchemaIsTheWorkers(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repositoryRoot, "deploy", "continuo", "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					Recipes struct {
						Properties struct {
							AllowedImages struct {
								Items struct {
									Pattern string `json:"pattern"`
								} `json:"items"`
							} `json:"allowedImages"`
						} `json:"properties"`
					} `json:"recipes"`
					Policy struct {
						Properties struct {
							Roles struct {
								PropertyNames struct {
									Enum []string `json:"enum"`
								} `json:"propertyNames"`
								AdditionalProperties struct {
									Items struct {
										Properties struct {
											Image struct {
												Pattern string `json:"pattern"`
											} `json:"image"`
										} `json:"properties"`
									} `json:"items"`
								} `json:"additionalProperties"`
							} `json:"roles"`
						} `json:"properties"`
					} `json:"policy"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	w := schema.Properties.Worker.Properties
	var roles []string
	for _, role := range pkgmodel.SecretRoles() {
		roles = append(roles, string(role))
	}
	assert.ElementsMatch(t, roles, w.Policy.Properties.Roles.PropertyNames.Enum)
	require.NotEmpty(t, w.Recipes.Properties.AllowedImages.Items.Pattern)
	assert.Equal(t, w.Recipes.Properties.AllowedImages.Items.Pattern, w.Policy.Properties.Roles.AdditionalProperties.Items.Properties.Image.Pattern)
}
