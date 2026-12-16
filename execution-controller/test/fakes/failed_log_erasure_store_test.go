package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake failed-log erasure store holds the behaviour every ports.FailedLogErasureStore
// shares, as the Postgres store does
// (TestFailedLogErasureStore_HoldsTheFailedLogErasureStoreContract).
func TestFakeFailedLogErasureStore_HoldsTheFailedLogErasureStoreContract(t *testing.T) {
	portstest.RunFailedLogErasureStoreContract(t, func(*testing.T) portstest.SeededFailedLogErasureStore {
		return fakes.NewFakeFailedLogErasureStore()
	})
}
