package checkjobstest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports/checkjobstest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	checkjobstest.RunContract(t, func(*testing.T) checkjobstest.Cluster { return checkjobstest.NewFake() })
}
