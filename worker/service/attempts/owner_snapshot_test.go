package attempts_test

import (
	"context"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The snapshot lists, in the order of their attempt ids, every attempt the
// worker holds, with the main container's start and the telemetry it knows: a
// Job it follows, a sealed record not yet stored with the Job it is sealed on,
// and a record with no Job (a Run that got none, an attempt whose Job
// vanished, or a Claim's unknown attempt) by a progress that names no accepted
// intent; SnapshotDone ends it. A record that was stored is no longer listed.
func TestTheSnapshotListsEveryAttemptTheWorkerHolds(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-2", Intent: 2, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	stored := attempt.Record{Attempt: "a-5", Intent: 5, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	at := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	started := time.Date(2026, 12, 7, 9, 1, 2, 0, time.UTC)
	jobs.jobs["job-2"] = heldJob("job-2", "a-2", onMachine(running(started), "machine-2", workerPlaced))
	jobs.jobs["job-2"].held.Intent, jobs.jobs["job-2"].sealed = 2, &sealed
	jobs.jobs["job-5"] = &fakeJob{held: ports.HeldJob{Name: "job-5", Attempt: "a-5", Intent: 5, CreatedAt: time.Now()},
		live: ended(0), sealed: &stored, storedAt: &at}
	jobs.taken["job-3"] = true
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(threeSecondsAhead()))
	// Restore found a-2 sealed, so a Job that runs is added the way a Run adds it.
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	created := r.next(t).Progress.Telemetry.JobCreatedAt
	r.jobs.set("job-1", onMachine(running(started), "machine-1", workerPlaced), "")
	require.NotNil(t, r.next(t).Progress.Running)
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-3", "job-3")))
	refused := r.nextExit(t)

	got := r.owner.Snapshot()

	require.Len(t, got, 6, "a-1's progress, a-2's progress and record, a-3's progress and record, SnapshotDone; a-5 is stored")
	main := &protocol.ContainerRunning{Container: "dbt-job", Main: true, Since: started}
	assert.Equal(t, protocol.Progress{Attempt: "a-1", AcceptedIntent: 1, Snapshot: true, Running: main,
		Telemetry: attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1"}}, *got[0].Progress)
	assert.Equal(t, protocol.Progress{Attempt: "a-2", AcceptedIntent: 2, Snapshot: true, Running: main,
		Telemetry: attempt.Telemetry{JobCreatedAt: createdOnTheDB, PodHasMachineAt: placedOnTheDB, PodName: "job-2-0", MachineName: "machine-2"}}, *got[1].Progress,
		"a worker that restarted tells the times Kubernetes gives")
	require.NotNil(t, got[2].Exit)
	assert.Equal(t, sealed.Digest, got[2].Exit.Digest, "the record follows the progress of its attempt")
	assert.Equal(t, protocol.Progress{Attempt: "a-3", Snapshot: true}, *got[3].Progress,
		"a record with no Job is listed without an accepted intent, so a refused Run is not taken as accepted")
	require.NotNil(t, got[4].Exit)
	assert.Equal(t, "a-3", got[4].Exit.Attempt)
	assert.Equal(t, refused.Ending, got[4].Exit.Ending)
	assert.NotNil(t, got[5].SnapshotDone)
}

// An attempt the owner acted on is listed in the snapshot from the moment
// its accepted progress can be read, and one that ended is listed with its
// exit record, whenever the snapshot is built.
func TestAnAttemptReportedIsAlwaysInTheSnapshot(t *testing.T) {
	r := start(t, newFakeJobs())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 20; i++ {
			att := "a-" + string(rune('a'+i))
			_ = r.owner.Take(context.Background(), run(i, att, "job-"+att))
		}
	}()
	listed := func(att string, withExit bool) bool {
		for _, m := range r.owner.Snapshot() {
			if m.Progress != nil && m.Progress.Attempt == att && m.Progress.Snapshot {
				return true
			}
			if withExit && m.Exit != nil && m.Exit.Attempt == att {
				return true
			}
		}
		return false
	}
	accepted := 0
	for accepted < 20 {
		m := r.next(t)
		require.NotNil(t, m.Progress)
		assert.True(t, listed(m.Progress.Attempt, false), "%s was reported accepted, so the snapshot lists it", m.Progress.Attempt)
		accepted++
	}
	wg.Wait()

	r.jobs.set("job-a-b", ended(0), "done")
	rec := r.nextExit(t)
	assert.True(t, listed(rec.Attempt, true), "an exit record sent is in the snapshot until it is stored")
}

// Welcome sends nothing again by itself: the sealed records go in the
// snapshot, and the periodic resend keeps sending them.
func TestWelcomedSendsNoRecordAgain(t *testing.T) {
	jobs := newFakeJobs()
	jobs.taken["job-1"] = true
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-1", "job-1")))
	r.nextExit(t)

	r.owner.Welcomed(0)

	select {
	case m := <-r.owner.Out():
		t.Fatalf("Welcomed sent %+v", m)
	case <-time.After(100 * time.Millisecond):
	}
}
