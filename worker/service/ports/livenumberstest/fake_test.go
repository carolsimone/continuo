package livenumberstest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports/livenumberstest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	livenumberstest.RunContract(t, func(*testing.T) livenumberstest.Watched { return livenumberstest.NewFake() })
}
