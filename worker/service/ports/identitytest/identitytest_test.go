package identitytest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/identitytest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	identitytest.RunContract(t, func(*testing.T) ports.IdentityStore { return &identitytest.Memory{} })
}

// A registered identity names its tenant, as a worker's certificate does.
func TestARegisteredIdentityNamesItsTenant(t *testing.T) {
	tenant, err := identitytest.Registered(t, "acme").Tenant()
	require.NoError(t, err)
	assert.Equal(t, "acme", tenant)
}
