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

// The files of a tenant's sealed folders are sealed, and no other key is: a
// tenant's topologies and backups, and every key outside a tenant's folder,
// are kept as they are.
func TestOnlyTheFilesOfATenantsSealedFoldersAreSealed(t *testing.T) {
	for _, key := range []string{
		"tenants/acme/logs/task-executions/sales/a/b/d1.log",
		"tenants/acme/run-results/task-executions/sales/a/b/d1.json",
		"tenants/acme/projects/sales/r42/manifest.json",
		"tenants/acme/seed-checks/r42/sales/seed.sales.fx.json",
		"tenants/acme/candidate-sql/r42/candidate_py.score.json",
	} {
		assert.True(t, tenantfiles.Sealed(key), "%q is sealed", key)
	}
	for _, key := range []string{
		"tenants/acme/topologies/r42/topology.json.gz",
		"tenants/acme/backups/catalog/2026-12-17.jsonl.gz",
		"tenants/acme/logs",
		"tenants/acme/logsx/a.log",
		"tenants//logs/a.log",
		"logs/task-executions/sales/a/b/d1.log",
		"sales/r42/odcs-bundle.json",
		"remediation/rel-1/try-1/model.sql",
		"",
	} {
		assert.False(t, tenantfiles.Sealed(key), "%q is not sealed", key)
	}
}
