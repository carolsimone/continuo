package repositorytest

import "testing"

func TestFakeTimedRuns_HoldsTheTimedRunContract(t *testing.T) {
	RunTimedRunContract(t, func(*testing.T) TimedRunStore { return &FakeTimedRuns{} })
}
