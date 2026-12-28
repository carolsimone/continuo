package liveoutput_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// numbersWith are live numbers that use memory bytes of memory, whose query list
// has a query of each kind of kinds.
func numbersWith(memory int64, kinds ...string) pkgmodel.LiveNumbers {
	n := pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntimeWork, MemoryBytes: &memory}
	for i, kind := range kinds {
		n.SoFar.Queries = append(n.SoFar.Queries, pkgmodel.ListedQuery{Position: int64(i + 1), Kind: kind})
	}
	return n
}

// A worker sends the live numbers of its own attempt: the store holds the newest
// ones, with the moment execution-controller took them.
func TestAWorkerSendsTheLiveNumbersOfItsOwnAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		ctx := t.Context()
		refused, err := r.svc.OpenNumbers(ctx, worker, r.attempt.ID)
		require.NoError(t, err)
		assert.Empty(t, refused)
		require.NoError(t, r.svc.TakeNumbers(ctx, r.attempt.ID, numbersWith(1, "SELECT")))
		time.Sleep(time.Second)
		require.NoError(t, r.svc.TakeNumbers(ctx, r.attempt.ID, numbersWith(2, "SELECT", "INSERT")))

		held, err := r.numbers.Read(ctx, r.attempt.ID)
		require.NoError(t, err)
		assert.Equal(t, map[uuid.UUID]model.KeptNumbers{r.attempt.ID: {At: time.Now().UTC(), LiveNumbers: numbersWith(2, "SELECT", "INSERT")}}, held)
	})
}

// A worker cannot send live numbers for an attempt that is not its own, of another
// worker or tenant, or for one execution-controller does not hold.
func TestLiveNumbersForAnotherWorkersAttemptAreRefused(t *testing.T) {
	r := newRig(t)
	for name, c := range map[string]struct {
		worker  workerconn.Identity
		attempt uuid.UUID
	}{
		"another worker":  {workerconn.Identity{TenantID: "acme", WorkerID: "w2"}, r.attempt.ID},
		"another tenant":  {workerconn.Identity{TenantID: "other", WorkerID: "w1"}, r.attempt.ID},
		"no such attempt": {worker, uuid.New()},
	} {
		t.Run(name, func(t *testing.T) {
			refused, err := r.svc.OpenNumbers(t.Context(), c.worker, c.attempt)
			require.NoError(t, err)
			assert.Contains(t, refused, "is not an attempt of worker "+c.worker.WorkerID)
		})
	}
}

// Numbers whose stage is none of the vocabulary's are malformed, and the store takes
// none of them.
func TestLiveNumbersOfNoStageAreMalformed(t *testing.T) {
	r := newRig(t)
	numbers := numbersWith(1)
	numbers.Stage = "lunch"
	assert.ErrorIs(t, r.svc.TakeNumbers(t.Context(), r.attempt.ID, numbers), liveoutput.ErrMalformed)
	held, err := r.numbers.Read(t.Context(), r.attempt.ID)
	require.NoError(t, err)
	assert.Empty(t, held)
}

// told are the events of the live numbers among the ones w got, one text for each:
// "numbers <memory>" or "queries <kinds>".
func (w *watcher) told() []string {
	out := []string{}
	for _, e := range w.seen() {
		switch {
		case e.Numbers != nil && len(e.Numbers.SoFar.Queries) > 0:
			out = append(out, "numbers with a query list")
		case e.Numbers != nil:
			out = append(out, fmt.Sprintf("numbers %d", *e.Numbers.MemoryBytes))
		case e.Queries != nil:
			kinds := "queries"
			for _, q := range *e.Queries {
				kinds += " " + q.Kind
			}
			out = append(out, kinds)
		}
	}
	return out
}

// newWatchedRig is newRig with the times of a watch as execution-controller has them,
// for the test clock.
func newWatchedRig(t *testing.T) rig {
	r := newRig(t)
	r.svc = liveoutput.New(liveoutput.Config{}, r.buffer, r.numbers, r.attempts, slog.New(slog.DiscardHandler))
	return r
}

// A watch sends the newest live numbers when it begins, and again within a second of
// new ones. It sends the query list with the first numbers and when it changed, ahead
// of the numbers that came with it, and never within the numbers.
func TestAWatchSendsTheNewestLiveNumbers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWatchedRig(t)
		take := func(n pkgmodel.LiveNumbers) { require.NoError(t, r.svc.TakeNumbers(t.Context(), r.attempt.ID, n)) }
		take(numbersWith(1, "SHOW"))
		w := watch(t, r, "")
		synctest.Wait()
		want := []string{"queries SHOW", "numbers 1"}
		assert.Equal(t, want, w.told())

		same := numbersWith(2)
		same.SameQueries = true
		take(same)
		time.Sleep(time.Second)
		synctest.Wait()
		want = append(want, "numbers 2")
		assert.Equal(t, want, w.told())

		take(numbersWith(3, "SHOW", "INSERT"))
		time.Sleep(time.Second)
		synctest.Wait()
		want = append(want, "queries SHOW INSERT", "numbers 3")
		assert.Equal(t, want, w.told())

		take(numbersWith(4))
		time.Sleep(time.Second)
		synctest.Wait()
		want = append(want, "queries", "numbers 4")
		assert.Equal(t, want, w.told(), "a list that lost its queries is sent too")

		time.Sleep(5 * time.Second)
		synctest.Wait()
		assert.Equal(t, want, w.told(), "nothing new, no event")
	})
}

// A watch of an attempt with no live numbers yet sends none, and the first ones within
// a second.
func TestAWatchWaitsForTheFirstLiveNumbers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWatchedRig(t)
		w := watch(t, r, "")
		time.Sleep(3500 * time.Millisecond)
		synctest.Wait()
		assert.Empty(t, w.told())
		require.NoError(t, r.svc.TakeNumbers(t.Context(), r.attempt.ID, numbersWith(1)))
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Equal(t, []string{"queries", "numbers 1"}, w.told())
	})
}

// Output and live numbers do not hold each other back: each entry is sent the moment
// it comes, and the numbers once a second, however many come between.
func TestOutputAndLiveNumbersDoNotHoldEachOtherBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWatchedRig(t)
		w := watch(t, r, "")
		time.Sleep(50 * time.Millisecond) // so that no entry comes just when the numbers are due
		for i := range 50 {               // 5 seconds
			require.NoError(t, r.svc.TakeNumbers(t.Context(), r.attempt.ID, numbersWith(int64(i))))
			require.NoError(t, r.svc.Take(t.Context(), r.attempt.ID, r.printed(uint64(i), "x")))
			synctest.Wait()
			require.Len(t, w.printed(), i+1, "the entry is sent at once")
			time.Sleep(100 * time.Millisecond)
		}
		synctest.Wait()
		assert.Equal(t, []string{"queries", "numbers 9", "numbers 19", "numbers 29", "numbers 39", "numbers 49"}, w.told())
	})
}

// The end of an attempt is in its report, so a watch sends no live numbers once the
// attempt ended.
func TestAWatchSendsNoLiveNumbersOfAnAttemptThatEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWatchedRig(t)
		require.NoError(t, r.svc.TakeNumbers(t.Context(), r.attempt.ID, numbersWith(1)))
		r.attempt.Status = pkgmodel.AttemptStatusSucceeded
		r.attempts.Set(r.attempt)
		w := watch(t, r, "")
		select {
		case err := <-w.done:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Fatal("the watch did not end")
		}
		assert.Empty(t, w.told())
	})
}

// failingNumbers is a store whose reads fail.
type failingNumbers struct{ err error }

func (f failingNumbers) Keep(context.Context, uuid.UUID, model.KeptNumbers) error { return f.err }
func (f failingNumbers) Read(context.Context, ...uuid.UUID) (map[uuid.UUID]model.KeptNumbers, error) {
	return nil, f.err
}

// A watch whose live numbers cannot be read ends with the error, as it does when the
// output cannot be, and the viewer opens it again.
func TestAWatchEndsWhenTheLiveNumbersCannotBeRead(t *testing.T) {
	r := newRig(t)
	r.svc = liveoutput.New(liveoutput.Config{}, r.buffer, failingNumbers{assert.AnError}, r.attempts, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := r.svc.Watch(ctx, r.taskID, 0, "", func(model.WatchEvent) error { return nil })
	assert.ErrorIs(t, err, assert.AnError)
}

// The live numbers of several attempts of a tenant come in one read, each under the
// task and number that name it. An attempt with no numbers yet, one of another tenant
// and one execution-controller does not hold are left out; one that ended keeps the
// last numbers it sent.
func TestTheLiveNumbersOfATenantsAttempts(t *testing.T) {
	r := newRig(t)
	ctx := t.Context()
	put := func(tenant string, status pkgmodel.AttemptStatus, memory int64) model.TaskAttempt {
		named := model.TaskAttempt{TaskID: uuid.New(), Attempt: 2}
		a := model.WatchedAttempt{ID: uuid.New(), TenantID: tenant, WorkerID: "w1", Status: status}
		r.attempts.Put(t, named.TaskID, named.Attempt, a)
		if memory > 0 {
			require.NoError(t, r.svc.TakeNumbers(ctx, a.ID, numbersWith(memory, "SELECT")))
		}
		return named
	}
	running := put("acme", pkgmodel.AttemptStatusRunning, 1)
	ended := put("acme", pkgmodel.AttemptStatusSucceeded, 2)
	silent := put("acme", pkgmodel.AttemptStatusRunning, 0)
	foreign := put("globex", pkgmodel.AttemptStatusRunning, 3)

	got, err := r.svc.LiveNumbers(ctx, "acme", []model.TaskAttempt{running, ended, silent, foreign, {TaskID: uuid.New()}})
	require.NoError(t, err)
	told := map[model.TaskAttempt]pkgmodel.LiveNumbers{}
	for named, numbers := range got {
		told[named] = numbers.LiveNumbers
	}
	assert.Equal(t, map[model.TaskAttempt]pkgmodel.LiveNumbers{running: numbersWith(1, "SELECT"), ended: numbersWith(2, "SELECT")}, told)
}

// A read of live numbers that fails says so, rather than leaving the attempts out.
func TestAFailedReadOfLiveNumbersIsAnError(t *testing.T) {
	r := newRig(t)
	svc := liveoutput.New(liveoutput.Config{}, r.buffer, failingNumbers{assert.AnError}, r.attempts, slog.New(slog.DiscardHandler))
	_, err := svc.LiveNumbers(t.Context(), worker.TenantID, []model.TaskAttempt{{TaskID: r.taskID}})
	assert.ErrorIs(t, err, assert.AnError)
}
