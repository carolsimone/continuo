package pausetest_test

import (
	"errors"
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports/pausetest"
)

// fakeSource drives the fake as the contract drives a ConfigMap.
type fakeSource struct{ *pausetest.Fake }

func (f fakeSource) Pause(testing.TB)   { f.Fake.Pause() }
func (f fakeSource) Unpause(testing.TB) { f.Fake.Unpause() }
func (f fakeSource) DropKey(testing.TB) { f.Fake.Unpause() }
func (f fakeSource) Delete(testing.TB)  { f.Missing() }

func (f fakeSource) WriteUnreadable(testing.TB) {
	f.Unreadable(errors.New(`its value "maybe" is no boolean (true or false)`))
}

func TestTheFakeKeepsTheContract(t *testing.T) {
	pausetest.RunContract(t, func(*testing.T) pausetest.Source {
		f := pausetest.NewFake("the key paused of ConfigMap continuo-worker-settings")
		f.Missing()
		return fakeSource{f}
	})
}
