package tenantfiles_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// A tenant's file sits in its folder, a project's file in the folder of the
// tenant's projects, and the tenant reads back from either key.
func TestEachTenantsFileSitsInItsFolder(t *testing.T) {
	log := tenantfiles.Key("acme", "logs/task-executions/sales/a/b/d1.log")
	assert.Equal(t, "tenants/acme/logs/task-executions/sales/a/b/d1.log", log)
	manifest := tenantfiles.ProjectKey("acme", "sales/r42/manifest.json")
	assert.Equal(t, "tenants/acme/projects/sales/r42/manifest.json", manifest)
	for _, key := range []string{log, manifest} {
		tenant, err := tenantfiles.TenantOf(key)
		require.NoError(t, err)
		assert.Equal(t, "acme", tenant)
	}
}

// A key in no tenant's folder names no tenant.
func TestAKeyInNoTenantsFolderNamesNoTenant(t *testing.T) {
	for _, key := range []string{"logs/x.log", "tenants/", "tenants//x.log", "tenants/acme", "tenants/acme/", ""} {
		_, err := tenantfiles.TenantOf(key)
		assert.ErrorIs(t, err, tenantfiles.ErrNotATenantKey, "%q", key)
	}
}

// The files of a tenant's sealed folders are sealed, and no other key is: a
// tenant's topologies and backups, and every key outside a tenant's folder,
// are kept as they are. The cases are a fixture topology-controller's tests
// read too (tests/fixtures/sealed_keys_v1.json), so its rule is this one.
func TestOnlyTheFilesOfATenantsSealedFoldersAreSealed(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "sealed_keys_v1.json"))
	require.NoError(t, err)
	var cases []struct {
		Key    string `json:"key"`
		Sealed bool   `json:"sealed"`
	}
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.NotEmpty(t, cases)
	for _, c := range cases {
		assert.Equal(t, c.Sealed, tenantfiles.Sealed(c.Key), "%q", c.Key)
	}
}
