package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake erasure store holds the behaviour every ports.ErasureStore
// shares, as the Postgres store does
// (TestErasureStore_HoldsTheErasureStoreContract).
func TestFakeErasureStore_HoldsTheErasureStoreContract(t *testing.T) {
	portstest.RunErasureStoreContract(t, func(*testing.T) portstest.SeededErasureStore {
		return fakes.NewFakeErasureStore()
	})
}
