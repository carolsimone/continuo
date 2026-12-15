package compileleg_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/stretchr/testify/assert"
)

func TestSeedCheckFilesLiveUnderOneFolderPerRelease(t *testing.T) {
	assert.Equal(t, "seed-checks/rel-1/", compileleg.SeedChecksPrefix("rel-1"))
	assert.Equal(t, "s3://continuo/seed-checks/rel-1/finance/", compileleg.SeedChecksFolder("continuo", "rel-1", "finance"))
	assert.Equal(t, "s3://continuo/seed-checks/rel-1/finance/seed.finance.fx_rates.json",
		compileleg.SeedCheckURI("continuo", "rel-1", "finance", "seed.finance.fx_rates"))
}
