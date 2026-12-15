package policy_test

import (
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const salesImage = "registry.acme.com/sales@sha256:4be1000000000000000000000000000000000000000000000000000000000000"

// designExample is an example policy file: the team image and the Python
// image get the warehouse login for their own commands, continuo's
// validation runtime for its op, and the verify login goes to every dbt command
// and the runtime's op.
func designExample() map[string][]policy.Entry {
	return map[string][]policy.Entry{
		"warehouse": {
			{Image: "registry.acme.com/sales", Commands: [][]string{{"dbt", "run"}, {"dbt", "test"}, {"dbt", "build"}, {"dbt", "seed"}}},
			{Image: "registry.acme.com/crm-python", Commands: [][]string{{"continuo-runtime", "run"}}},
			{Image: "ghcr.io/carolsimone/continuo-python-runtime-postgres", Commands: [][]string{{"continuo-runtime", "validation-op"}}},
		},
		"warehouse_verify": {
			{Image: "registry.acme.com/sales", Commands: [][]string{{"dbt"}}},
			{Image: "ghcr.io/carolsimone/continuo-python-runtime-postgres", Commands: [][]string{{"continuo-runtime", "validation-op"}}},
		},
	}
}

func TestTheDesignsExampleFileReads(t *testing.T) {
	f, err := policy.New(designExample())
	require.NoError(t, err)
	assert.Equal(t, policy.Allowed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run", "--select", "x"}))
	assert.Equal(t, policy.Allowed, f.Allows(pkgmodel.SecretRoleWarehouseVerify, salesImage, []string{"dbt", "run-operation", "x"}))
}

// Every malformed file is unreadable, and the message names what is wrong,
// with the role and the entry it is in, so the operator can find it.
func TestAMalformedFileIsUnreadableNamingWhereItIsWrong(t *testing.T) {
	dbt := [][]string{{"dbt"}}
	for _, c := range []struct {
		name  string
		roles map[string][]policy.Entry
		want  string
	}{
		{"an unknown role", map[string][]policy.Entry{"admin": {{Image: "acme/sales", Commands: dbt}}},
			"role admin is no secret role the worker knows"},
		{"no image", map[string][]policy.Entry{"warehouse": {{Commands: dbt}}}, "role warehouse, entry 1: no image"},
		{"an image with a digest", map[string][]policy.Entry{"warehouse": {{Image: "acme/sales@sha256:abc", Commands: dbt}}},
			"role warehouse, entry 1 (acme/sales@sha256:abc): the image is not a repository"},
		{"an image with a tag", map[string][]policy.Entry{"warehouse": {{Image: "ok", Commands: dbt}, {Image: "acme/sales:1", Commands: dbt}}},
			"role warehouse, entry 2 (acme/sales:1): the image is not a repository"},
		{"no commands", map[string][]policy.Entry{"warehouse": {{Image: "acme/sales"}}}, "role warehouse, entry 1 (acme/sales): no commands"},
		{"an empty command", map[string][]policy.Entry{"csv_source": {{Image: "acme/sales", Commands: [][]string{{"dbt", "run"}, {}}}}},
			"role csv_source, entry 1 (acme/sales): command 2 is empty, which would allow every command"},
		{"an empty word", map[string][]policy.Entry{"warehouse": {{Image: "acme/sales", Commands: [][]string{{"dbt", ""}}}}},
			"role warehouse, entry 1 (acme/sales): command 1 has an empty word"},
	} {
		_, err := policy.New(c.roles)
		require.Error(t, err, c.name)
		assert.Contains(t, err.Error(), c.want, c.name)
	}
}

// The first fault, in the order of the role names, is the one a file names.
func TestAFileWithTwoFaultsNamesTheFirstRole(t *testing.T) {
	for range 20 {
		_, err := policy.New(map[string][]policy.Entry{"warehouse_verify": {{}}, "csv_source": {{}}, "warehouse": {{}}})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "role csv_source")
	}
}

// A file that names no role, and a role with no entry, give the role to no
// container.
func TestARoleWithNoEntryGoesToNoContainer(t *testing.T) {
	for _, roles := range []map[string][]policy.Entry{nil, {"warehouse": nil}} {
		f, err := policy.New(roles)
		require.NoError(t, err)
		assert.Equal(t, policy.ImageNotListed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run"}))
	}
}

// The file is an allow list: a role it does not name goes to no container, an
// image goes only where an entry of the role lists its repository, at a "/",
// and a command runs only when its first words are an entry's words.
func TestTheFileAllowsOnlyWhatItLists(t *testing.T) {
	f, err := policy.New(map[string][]policy.Entry{"warehouse": {
		{Image: "registry.acme.com/sales", Commands: [][]string{{"dbt", "run"}, {"dbt", "seed"}}},
		{Image: "acme/sales", Commands: [][]string{{"dbt", "test"}}},
	}})
	require.NoError(t, err)
	digest := "@sha256:" + "4be1000000000000000000000000000000000000000000000000000000000000"
	for _, c := range []struct {
		name    string
		role    pkgmodel.SecretRole
		image   string
		command []string
		want    policy.Verdict
	}{
		{"a listed command", pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run", "--select", "fct_orders"}, policy.Allowed},
		{"another word", pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run-operation", "grant"}, policy.CommandNotListed},
		{"fewer words", pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt"}, policy.CommandNotListed},
		{"no command", pkgmodel.SecretRoleWarehouse, salesImage, nil, policy.CommandNotListed},
		{"a path is another word", pkgmodel.SecretRoleWarehouse, salesImage, []string{"/usr/bin/dbt", "run"}, policy.CommandNotListed},
		{"a role the file does not name", pkgmodel.SecretRoleWarehouseVerify, salesImage, []string{"dbt", "run"}, policy.ImageNotListed},
		{"below the repository", pkgmodel.SecretRoleWarehouse, "registry.acme.com/sales/x" + digest, []string{"dbt", "seed"}, policy.Allowed},
		{"a repository that only starts the same", pkgmodel.SecretRoleWarehouse, "registry.acme.com/salesforce" + digest, []string{"dbt", "run"}, policy.ImageNotListed},
		{"a Docker Hub name", pkgmodel.SecretRoleWarehouse, "acme/sales" + digest, []string{"dbt", "test"}, policy.Allowed},
		{"a Docker Hub name spelled whole", pkgmodel.SecretRoleWarehouse, "docker.io/acme/sales" + digest, []string{"dbt", "test"}, policy.Allowed},
		{"each entry its own commands", pkgmodel.SecretRoleWarehouse, "acme/sales" + digest, []string{"dbt", "run"}, policy.CommandNotListed},
		{"an image that is no reference", pkgmodel.SecretRoleWarehouse, "Registry.acme.com/SALES", []string{"dbt", "run"}, policy.ImageNotListed},
	} {
		assert.Equal(t, c.want, f.Allows(c.role, c.image, c.command), c.name)
	}
}

// Two entries of one image add up: a command passes when any entry that
// lists the image lists it.
func TestTwoEntriesOfOneImageAddUp(t *testing.T) {
	f, err := policy.New(map[string][]policy.Entry{"warehouse": {
		{Image: "registry.acme.com", Commands: [][]string{{"dbt", "run"}}},
		{Image: "registry.acme.com/sales", Commands: [][]string{{"dbt", "seed"}}},
	}})
	require.NoError(t, err)
	assert.Equal(t, policy.Allowed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "run"}))
	assert.Equal(t, policy.Allowed, f.Allows(pkgmodel.SecretRoleWarehouse, salesImage, []string{"dbt", "seed"}))
}

// The worker checks the command a wrapper runs: the words after the
// wrapper's first "--", read again while they start with a wrapper, so mask
// around continuo-dbt is read through both.
func TestTheCommandIsReadThroughTheWrappers(t *testing.T) {
	wrappers := []string{"/continuo-bin/mask", "/continuo-bin/continuo-dbt"}
	for _, c := range []struct {
		name    string
		argv    []string
		want    []string
		checked bool
	}{
		{"a plain command", []string{"dbt", "run", "--select", "fct_orders"}, []string{"dbt", "run", "--select", "fct_orders"}, true},
		{"mask", []string{"/continuo-bin/mask", "--", "dbt", "run", "--select", "fct_orders"}, []string{"dbt", "run", "--select", "fct_orders"}, true},
		{"continuo-dbt", []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--full-refresh=analytics.fx", "--", "dbt", "seed", "--select", "fx"},
			[]string{"dbt", "seed", "--select", "fx"}, true},
		{"mask around continuo-dbt", []string{"/continuo-bin/mask", "--", "/continuo-bin/continuo-dbt", "--workdir=/work", "--", "dbt", "seed"},
			[]string{"dbt", "seed"}, true},
		{"a wrapper with no separator", []string{"/continuo-bin/continuo-dbt", "dbt", "run"}, nil, false},
		{"a wrapper with nothing after its separator", []string{"/continuo-bin/mask", "--"}, nil, false},
		{"a path that is no wrapper", []string{"/tmp/continuo-dbt", "--", "dbt", "run"}, []string{"/tmp/continuo-dbt", "--", "dbt", "run"}, true},
		{"the wrapper's name alone", []string{"continuo-dbt", "--", "dbt", "run"}, []string{"continuo-dbt", "--", "dbt", "run"}, true},
		{"no command", nil, nil, false},
	} {
		got, ok := policy.Command(c.argv, wrappers)
		assert.Equal(t, c.checked, ok, c.name)
		assert.Equal(t, c.want, got, c.name)
	}
}
