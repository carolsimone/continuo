package k8spolicy_test

import (
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/adapters/k8spolicy"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const salesImage = "registry.acme.com/sales@sha256:4be1000000000000000000000000000000000000000000000000000000000000"

// A file that gives the warehouse login to a team image, a Python image and
// continuo's validation runtime, each for its own commands, and the verify
// login to every dbt command, reads, and allows what it lists.
func TestAnExampleFileParses(t *testing.T) {
	f, err := k8spolicy.Parse([]byte(`
# ConfigMap continuo-worker-policy, kept by acme
roles:
  warehouse:
    - image: registry.acme.com/sales
      commands: [[dbt, run], [dbt, test], [dbt, build], [dbt, seed]]
    - image: registry.acme.com/crm-python
      commands: [[continuo-runtime, run]]
    - image: ghcr.io/carolsimone/continuo-python-runtime-postgres
      commands: [[continuo-runtime, validation-op]]
  warehouse_verify:
    - image: registry.acme.com/sales
      commands: [[dbt]]
    - image: ghcr.io/carolsimone/continuo-python-runtime-postgres
      commands: [[continuo-runtime, validation-op]]
`))
	require.NoError(t, err)
	assert.Equal(t, policy.Allowed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "seed", "--select", "fx"}))
	assert.Equal(t, policy.CommandNotListed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run-operation", "x"}))
	assert.Equal(t, policy.ImageNotListed, f.Allows(pkgmodel.SecretRoleCSVSource, salesImage, []string{"dbt", "run"}))
}

// A role with no entry, written with nothing after its colon or as an empty
// list, goes to no container; a file with an empty map of roles gives no
// role to any container.
func TestEmptyRolesReadAsNoEntry(t *testing.T) {
	for _, file := range []string{"roles: {}", "roles:\n  warehouse:\n", "roles:\n  warehouse: []\n"} {
		f, err := k8spolicy.Parse([]byte(file))
		require.NoError(t, err, file)
		assert.Equal(t, policy.ImageNotListed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run"}), file)
	}
}

// The file is read strictly: anything it cannot be sure of makes it
// unreadable, naming the problem, so a typo never widens or narrows the file
// unnoticed.
func TestAFileThatDoesNotFollowTheFormatIsUnreadable(t *testing.T) {
	for _, c := range []struct{ name, file, want string }{
		{"empty", ``, "the file is empty"},
		{"no roles", "{}", "the file has no roles"},
		{"null roles", "roles:", "the file has no roles"},
		{"not YAML", "roles: [", "yaml"},
		{"roles as a list", "roles: [warehouse]", "cannot unmarshal"},
		{"an unknown key", "roles: {}\nrole: {}", "field role not found"},
		{"an unknown key of an entry", "roles:\n  warehouse:\n    - image: acme/sales\n      command: [[dbt]]", "field command not found"},
		{"a role named twice", "roles:\n  warehouse: []\n  warehouse: []", "already defined"},
		{"two documents", "roles: {}\n---\nroles: {}", "more than one document"},
		{"a fault of the domain", "roles:\n  warehouse:\n    - image: acme/sales", "role warehouse, entry 1 (acme/sales): no commands"},
		{"a null word", "roles:\n  warehouse:\n    - image: acme/sales\n      commands: [[dbt, null]]", "a word that is no string"},
		{"a null command", "roles:\n  warehouse:\n    - image: acme/sales\n      commands: [[dbt, run], null]", "a command that is no list of words"},
		{"a number for a word", "roles:\n  warehouse:\n    - image: acme/sales\n      commands: [[dbt, 1]]", "a word that is no string"},
		{"a null image", "roles:\n  warehouse:\n    - image: null\n      commands: [[dbt]]", "no image"},
		{"a null entry", "roles:\n  warehouse:\n    - null", "role warehouse, entry 1: an entry that is no mapping"},
	} {
		_, err := k8spolicy.Parse([]byte(c.file))
		require.Error(t, err, c.name)
		assert.Contains(t, err.Error(), c.want, c.name)
	}
}
