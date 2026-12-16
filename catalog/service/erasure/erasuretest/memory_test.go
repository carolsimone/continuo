package erasuretest_test

import (
	"testing"

	"github.com/carolsimone/continuo/catalog/service/erasure/erasuretest"
)

func TestMemoryHoldsThePrecedentErasureContract(t *testing.T) {
	erasuretest.RunPrecedentErasureContract(t, func(*testing.T) erasuretest.Store {
		return erasuretest.NewMemory()
	})
}
