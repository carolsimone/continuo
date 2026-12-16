package failedlogerasuretest_test

import (
	"testing"

	"github.com/carolsimone/continuo/catalog/service/failedlogerasure/failedlogerasuretest"
)

func TestMemoryHoldsThePrecedentFailedLogErasureContract(t *testing.T) {
	failedlogerasuretest.RunPrecedentFailedLogErasureContract(t, func(*testing.T) failedlogerasuretest.Store {
		return failedlogerasuretest.NewMemory()
	})
}
