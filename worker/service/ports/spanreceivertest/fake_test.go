package spanreceivertest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports/spanreceivertest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	spanreceivertest.RunContract(t, func(*testing.T) spanreceivertest.Receiver { return spanreceivertest.NewFake() })
}
