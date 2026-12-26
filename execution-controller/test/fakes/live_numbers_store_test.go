package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake live numbers store holds the behaviour every ports.LiveNumbersStore
// shares, as the Redis adapter does
// (TestLiveNumbersStore_HoldsTheLiveNumbersStoreContract).
func TestFakeLiveNumbersStore_HoldsTheLiveNumbersStoreContract(t *testing.T) {
	portstest.RunLiveNumbersStoreContract(t, func(*testing.T) ports.LiveNumbersStore { return fakes.NewFakeLiveNumbersStore() })
}
