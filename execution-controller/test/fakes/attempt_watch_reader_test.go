package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake attempt reader holds the behaviour every ports.AttemptWatchReader
// shares, as the Postgres reader does
// (TestAttemptWatchReader_HoldsTheAttemptWatchReaderContract).
func TestFakeAttemptWatchReader_HoldsTheAttemptWatchReaderContract(t *testing.T) {
	portstest.RunAttemptWatchReaderContract(t, func(*testing.T) portstest.WatchedAttempts {
		return fakes.NewFakeAttemptWatchReader()
	})
}
