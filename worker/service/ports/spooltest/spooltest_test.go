package spooltest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	spooltest.RunContract(t, func(*testing.T) ports.LogSpool { return spooltest.NewFake() })
}
