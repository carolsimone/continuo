package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake failed-log objects hold the behaviour every
// ports.FailedLogObjects shares, as s3.FailedLogObjects does
// (TestFailedLogObjects_HoldsTheFailedLogObjectsContract).
func TestFakeFailedLogObjects_HoldsTheFailedLogObjectsContract(t *testing.T) {
	portstest.RunFailedLogObjectsContract(t, func(*testing.T) portstest.StoredObjects {
		return fakes.NewFakeFailedLogObjects()
	})
}
