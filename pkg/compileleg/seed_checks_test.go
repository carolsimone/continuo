package compileleg_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeedCheckFilesLiveUnderOneFolderPerRelease(t *testing.T) {
	assert.Equal(t, "tenants/acme/seed-checks/rel-1/", compileleg.SeedChecksPrefix("acme", "rel-1"))
	assert.Equal(t, "s3://continuo/tenants/acme/seed-checks/rel-1/finance/", compileleg.SeedChecksFolder("continuo", "acme", "rel-1", "finance"))
	assert.Equal(t, "s3://continuo/tenants/acme/seed-checks/rel-1/finance/seed.finance.fx_rates.json",
		compileleg.SeedCheckURI("continuo", "acme", "rel-1", "finance", "seed.finance.fx_rates"))
}

func TestASeedCheckFilesAddressNamesItsReleaseProjectAndFile(t *testing.T) {
	got, err := compileleg.ParseSeedCheckURI("s3://continuo/tenants/acme/seed-checks/rel-1/finance/seed.finance.fx_rates.json")
	require.NoError(t, err)
	assert.Equal(t, compileleg.SeedCheckFile{Tenant: "acme", ReleaseID: "rel-1", Project: "finance", FileName: "seed.finance.fx_rates.json"}, got)

	for _, uri := range []string{
		"s3://continuo/seed-checks/rel-1/finance/seed.finance.fx_rates.json",
		"s3://continuo/tenants//seed-checks/rel-1/finance/seed.json",
		"s3://continuo/other/acme/seed-checks/rel-1/finance/seed.json",
		"tenants/acme/seed-checks/rel-1/finance/seed.finance.fx_rates.json",
		"s3://continuo/tenants/acme/compiled/rel-1/finance/seed.finance.fx_rates.json",
		"s3://continuo/tenants/acme/seed-checks/rel-1/seed.finance.fx_rates.json",
		"s3://continuo/tenants/acme/seed-checks/rel-1/finance/sub/seed.json",
		"s3://continuo/tenants/acme/seed-checks//finance/seed.json",
		"s3:///tenants/acme/seed-checks/rel-1/finance/seed.json",
	} {
		_, err := compileleg.ParseSeedCheckURI(uri)
		assert.Error(t, err, uri)
	}
}
