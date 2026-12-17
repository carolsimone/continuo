package tenantfiles_test

import (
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
