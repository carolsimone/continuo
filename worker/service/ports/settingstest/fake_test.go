package settingstest_test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/carolsimone/continuo/worker/config"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/settingstest"
	"github.com/stretchr/testify/require"
)

// fakeSource drives the fake as the contract drives a ConfigMap: it sets what
// the keys mean, all at once.
type fakeSource struct{ *settingstest.Fake }

func (f fakeSource) Write(t testing.TB, k settingstest.Keys) {
	want := settingstest.NewFake()
	if paused, err := strconv.ParseBool(k.Paused); k.Paused != "" && err != nil {
		want.UnreadablePause(fmt.Errorf("its value %q is no boolean (true or false)", k.Paused))
	} else if paused {
		want.Pause()
	}
	if k.MaxJobSize == "" {
		want.Hold(jobsize.DefaultMax())
	} else if most, err := config.ParseMaxJobSize([]byte(k.MaxJobSize)); err != nil {
		want.UnreadableMax(err)
	} else {
		want.Hold(most)
	}
	f.Set(want.Current())
}

func (f fakeSource) Delete(testing.TB) { f.Missing() }

func TestTheFakeKeepsTheContract(t *testing.T) {
	settingstest.RunContract(t, func(*testing.T) settingstest.Source {
		f := settingstest.NewFake()
		f.Missing()
		return fakeSource{f}
	})
}

// A fake no test changed takes every Run: it is not paused and its maximum
// bounds nothing.
func TestANewFakeBoundsNothing(t *testing.T) {
	require.Equal(t, ports.CurrentSettings{}, settingstest.NewFake().Current())
}
