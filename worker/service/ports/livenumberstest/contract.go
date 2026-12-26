package livenumberstest

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
)

// Watched is a ports.LiveNumbers with what the people who watch its attempts see.
type Watched interface {
	ports.LiveNumbers
	// Newest returns the newest numbers of the attempt that got to them, with their
	// query list; found is false when none did.
	Newest(attemptID string) (numbers model.LiveNumbers, found bool)
	// Released reports whether the numbers of an attempt that was told of have ended
	// for them.
	Released(attemptID string) bool
}

// arrivesWithin is how long numbers may take to get to the people who watch.
const arrivesWithin = 2 * time.Second

// RunContract holds what newWatched returns to the behaviour every
// ports.LiveNumbers shares: the numbers told last arrive within two seconds, with
// their query list also when it is the one of the numbers before, each attempt has
// its own, and a release ends one attempt alone. Each case runs in a bubble of its
// own time, where waiting takes none.
func RunContract(t *testing.T, newWatched func(t *testing.T) Watched) {
	run := func(name string, test func(t *testing.T, w Watched)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { test(t, newWatched(t)) })
		})
	}
	// using are the numbers of an attempt whose container uses that many bytes of
	// memory and whose runtime sent one query of each kind.
	using := func(bytes int64, kinds ...string) model.LiveNumbers {
		numbers := model.LiveNumbers{Stage: model.AttemptStageRuntimeWork, MemoryBytes: &bytes}
		for i, kind := range kinds {
			numbers.SoFar.Queries = append(numbers.SoFar.Queries, model.ListedQuery{Position: int64(i + 1), Kind: kind, Time: time.Second})
		}
		return numbers
	}
	shows := func(t *testing.T, w Watched, attemptID string, want model.LiveNumbers) {
		t.Helper()
		got, found := w.Newest(attemptID)
		assert.True(t, found, "%s has numbers", attemptID)
		assert.Equal(t, want, got, "the newest numbers of %s", attemptID)
	}

	run("the numbers told last arrive with their query list, each attempt's its own", func(t *testing.T, w Watched) {
		_, found := w.Newest("a-1")
		assert.False(t, found, "nothing was told yet")

		w.Told("a-1", using(1, "SELECT"))
		w.Told("a-1", using(2, "SELECT"))
		w.Told("a-2", using(7))
		time.Sleep(arrivesWithin)
		shows(t, w, "a-1", using(2, "SELECT"))
		shows(t, w, "a-2", using(7))

		w.Told("a-1", using(3, "SELECT"))
		time.Sleep(arrivesWithin)
		shows(t, w, "a-1", using(3, "SELECT"))

		w.Told("a-1", using(4, "SELECT", "INSERT"))
		time.Sleep(arrivesWithin)
		shows(t, w, "a-1", using(4, "SELECT", "INSERT"))
	})

	run("a release ends one attempt alone", func(t *testing.T, w Watched) {
		w.Told("a-1", using(1))
		w.Told("a-2", using(7))
		time.Sleep(arrivesWithin)
		assert.False(t, w.Released("a-1"), "a-1 goes on")

		w.Release("a-1")
		w.Release("a-3") // never told of
		assert.True(t, w.Released("a-1"), "a-1 has ended")
		assert.False(t, w.Released("a-2"), "a-2 goes on")

		w.Told("a-2", using(8))
		time.Sleep(arrivesWithin)
		shows(t, w, "a-1", using(1))
		shows(t, w, "a-2", using(8))
	})
}
