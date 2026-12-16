package fakes_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

func TestFakeLogReadRelay_HoldsTheLogReadRelayContract(t *testing.T) {
	portstest.RunLogReadRelayContract(t, func(_ *testing.T, stall time.Duration) ports.LogReadRelay {
		return fakes.NewFakeLogReadRelay(stall)
	})
}
