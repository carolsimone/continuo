package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

func TestFakeLogReadRelay_HoldsTheLogReadRelayContract(t *testing.T) {
	portstest.RunLogReadRelayContract(t, func(*testing.T) ports.LogReadRelay { return fakes.NewFakeLogReadRelay() })
}
