package compileleg_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeedCheckFilesLiveUnderOneFolderPerRelease(t *testing.T) {
	assert.Equal(t, "seed-checks/rel-1/", compileleg.SeedChecksPrefix("rel-1"))
	assert.Equal(t, "s3://continuo/seed-checks/rel-1/finance/", compileleg.SeedChecksFolder("continuo", "rel-1", "finance"))
	assert.Equal(t, "s3://continuo/seed-checks/rel-1/finance/seed.finance.fx_rates.json",
		compileleg.SeedCheckURI("continuo", "rel-1", "finance", "seed.finance.fx_rates"))
}

func TestASeedCheckFilesAddressNamesItsReleaseProjectAndFile(t *testing.T) {
	got, err := compileleg.ParseSeedCheckURI("s3://continuo/seed-checks/rel-1/finance/seed.finance.fx_rates.json")
	require.NoError(t, err)
	assert.Equal(t, compileleg.SeedCheckFile{ReleaseID: "rel-1", Project: "finance", FileName: "seed.finance.fx_rates.json"}, got)

	for _, uri := range []string{
		"seed-checks/rel-1/finance/seed.finance.fx_rates.json",
		"s3://continuo/compiled/rel-1/finance/seed.finance.fx_rates.json",
		"s3://continuo/seed-checks/rel-1/seed.finance.fx_rates.json",
		"s3://continuo/seed-checks/rel-1/finance/sub/seed.json",
		"s3://continuo/seed-checks//finance/seed.json",
		"s3:///seed-checks/rel-1/finance/seed.json",
	} {
		_, err := compileleg.ParseSeedCheckURI(uri)
		assert.Error(t, err, uri)
	}
}
