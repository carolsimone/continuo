package attempts_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// firstPod is the pod of attempt a-1, whose telemetry process sends in these
// tests.
var firstPod = telemetry.Sender{Pod: "job-1-0", Job: "job-1", Attempt: "a-1"}

// The clock of the pod's machine is 40 seconds behind the worker's, which is 3
// seconds ahead of continuo's server time. The main container started at
// maskStarted by the first, and at mainStartedOnTheDB by the last.
var (
	aheadOfMachine     = 40 * time.Second
	maskStarted        = time.Date(2026, 12, 23, 8, 59, 23, 500_000_000, time.UTC)
	mainStarted        = time.Date(2026, 12, 23, 9, 0, 3, 500_000_000, time.UTC)
	mainStartedOnTheDB = time.Date(2026, 12, 23, 9, 0, 0, 500_000_000, time.UTC)
)

// sentAt is a traces request of a dbt node, made after the main container ran for
// so long, with one query of a second for each second it ran.
func sentAt(ran time.Duration) telemetry.Request {
	r := telemetry.Request{Kind: telemetry.KindTraces, Runtime: &telemetry.Runtime{Started: maskStarted, Ended: maskStarted.Add(ran),
		ClockOffset: &aheadOfMachine, Program: pkgmodel.NodeRuntimeDbt, StartTime: new(ran), WarehouseTime: new(ran), WorkTime: new(ran),
		Totals: []pkgmodel.QueryTotals{{Kind: "SELECT", Count: int64(ran / time.Second), Time: ran}}}}
	for i := range int64(ran / time.Second) {
		sent := maskStarted.Add(time.Duration(i) * time.Second)
		r.Queries = append(r.Queries, telemetry.Query{ID: fmt.Sprint(i), Kind: "SELECT", Position: i + 1, Sent: sent, Ended: sent.Add(time.Second)})
	}
	return r
}

// sentSince is sentAt(ran) as the pod sends it when the worker took what sentAt(before)
// has: with the queries that ended since.
func sentSince(before, ran time.Duration) telemetry.Request {
	r := sentAt(ran)
	r.Queries = r.Queries[before/time.Second:]
	return r
}

// withCode is r, a request made after the node's code started, which it did after
// the main container ran for so long.
func withCode(r telemetry.Request, ran time.Duration) telemetry.Request {
	r.Runtime.CodeStarted = new(maskStarted.Add(ran))
	return r
}

// lastSend is r as the attempt's last send, so that the runtime exited then.
func lastSend(r telemetry.Request) telemetry.Request {
	r.Runtime.LastSend = true
	return r
}

// used is a metrics request read at the same time as sentAt(ran).
func used(ran time.Duration, cpu time.Duration, peak int64) telemetry.Request {
	at := maskStarted.Add(ran)
	return telemetry.Request{Kind: telemetry.KindMetrics, Usage: telemetry.Usage{
		CPUTime: &telemetry.Reading[time.Duration]{Value: cpu, At: at}, MemoryPeak: &telemetry.Reading[int64]{Value: peak, At: at}}}
}

// runningOnMachine is an owner with the settings of cfg whose attempt a-1 runs in
// the pod job-1-0, all of which it told, and what it told of the attempt last.
func runningOnMachine(t *testing.T, cfg attempts.Config, opts ...attempts.Option) (rig, protocol.Progress) {
	t.Helper()
	r := startWith(t, newFakeJobs(), cfg, append(opts, attempts.WithClock(threeSecondsAhead()))...)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", onMachine(running(time.Now()), "machine-1", workerPlaced), "")
	told := r.next(t).Progress
	require.NotNil(t, told)
	require.NotNil(t, told.Running)
	return r, *told
}

// keeps hands the owner each request of the attempt's pod, which it keeps.
func (r rig) keeps(t *testing.T, requests ...telemetry.Request) {
	t.Helper()
	for _, request := range requests {
		require.True(t, r.owner.KeepTelemetry(firstPod, request), "%+v", request)
	}
}

// The worker tells at once that the node's code started, to continuo's server
// time, though the pod's machine and the worker have clocks of their own. When
// the main container started goes along with it: Kubernetes told already that it
// runs, and each Progress costs execution-controller a transaction.
func TestTheStartOfTheNodesCodeIsToldAtOnce(t *testing.T) {
	r, want := runningOnMachine(t, attempts.Config{Check: time.Hour})
	r.keeps(t, used(time.Second, time.Second, 100), sentAt(time.Second))
	r.nothingFor(t, 50*time.Millisecond)

	r.keeps(t, withCode(sentAt(3*time.Second), 2500*time.Millisecond))

	want.Telemetry.MainContainerStartedAt = mainStartedOnTheDB
	want.Telemetry.CodeStartedAt = mainStartedOnTheDB.Add(2500 * time.Millisecond)
	assert.Equal(t, want, *r.next(t).Progress)
	r.keeps(t, withCode(sentAt(4*time.Second), 2500*time.Millisecond))
	r.nothingFor(t, 50*time.Millisecond)
}

// A moment inside the pod that is news alone waits for the next periodic check:
// when the main container started, and when the node's runtime exited, which the
// exit record tells a moment later.
func TestAMomentInsideThePodThatCanWaitIsToldAtTheNextCheck(t *testing.T) {
	r, want := runningOnMachine(t, attempts.Config{})
	r.keeps(t, sentAt(time.Second))

	want.Telemetry.MainContainerStartedAt = mainStartedOnTheDB
	assert.Equal(t, want, *r.next(t).Progress)

	r.keeps(t, lastSend(sentAt(2*time.Second)))

	want.Telemetry.RuntimeExitedAt = mainStartedOnTheDB.Add(2 * time.Second)
	assert.Equal(t, want, *r.next(t).Progress)
	r.nothingFor(t, 50*time.Millisecond)
}

// waitedFor is the log copies of an owner whose attempt ends once. It closes began
// when the owner starts to wait until the bucket holds the attempt's log.
type waitedFor struct {
	ports.LogCopies
	began chan struct{}
}

func (w waitedFor) Copied(ctx context.Context, attemptID, container string) ports.FullLog {
	close(w.began)
	return w.LogCopies.Copied(ctx, attemptID, container)
}

// The record of an attempt that ended can wait for minutes until a slow bucket
// holds the attempt's log. A last send that was still on its way when the attempt
// ended counts meanwhile: the worker tells when the runtime exited, so the wait does
// not look like the node's work, and the record has the numbers.
func TestTheRuntimesExitIsToldWhileTheRecordWaitsForTheLog(t *testing.T) {
	slow := newBucketRig(t)
	slow.bucket.Stall()
	log := waitedFor{LogCopies: slow.copies, began: make(chan struct{})}
	r := startWith(t, slow.jobs, attempts.Config{Check: 50 * time.Millisecond, StoreWait: time.Minute},
		attempts.WithClock(threeSecondsAhead()), attempts.WithLogCopies(log))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", onMachine(running(time.Now()), "machine-1", workerPlaced), "")
	require.NotNil(t, r.next(t).Progress.Running)

	r.keeps(t, withCode(sentAt(time.Second), 500*time.Millisecond))
	require.Equal(t, mainStartedOnTheDB.Add(500*time.Millisecond), r.next(t).Progress.Telemetry.CodeStartedAt)

	r.jobs.set("job-1", ended(0), "done")
	select {
	case <-log.began:
	case <-time.After(5 * time.Second):
		t.Fatal("the owner did not wait for the log")
	}
	r.keeps(t, lastSend(withCode(sentAt(2*time.Second), 500*time.Millisecond)))

	told := r.next(t).Progress
	require.NotNil(t, told, "the exit record waits for the log")
	assert.Equal(t, mainStartedOnTheDB.Add(2*time.Second), told.Telemetry.RuntimeExitedAt)
	slow.bucket.Unstall()
	exit := r.next(t).Exit
	require.NotNil(t, exit)
	assert.Len(t, exit.NodeTelemetry.Queries, 2)
}

// The worker keeps what a pod sends only for an attempt it follows. Any other
// answer than a yes makes the pod send its queries again.
func TestASendIsKeptOnlyForAnAttemptTheWorkerFollows(t *testing.T) {
	r, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})

	assert.False(t, r.owner.KeepTelemetry(telemetry.Sender{Pod: "job-9-0", Job: "job-9", Attempt: "a-9"}, sentAt(time.Second)), "no such Job")
	assert.False(t, r.owner.KeepTelemetry(telemetry.Sender{Pod: "job-1-0", Job: "job-1", Attempt: "a-0"}, sentAt(time.Second)), "the Job is another attempt's")
	assert.True(t, r.owner.KeepTelemetry(firstPod, sentAt(time.Second)))

	r.jobs.set("job-1", ended(0), "")
	r.nextExit(t)
	assert.False(t, r.owner.KeepTelemetry(firstPod, lastSend(sentAt(2*time.Second))), "its exit record is sealed")
}

// endsUpToTheSeal ends attempt a-1 as end shows, and returns once the owner seals
// its exit record, which has the attempt's numbers by then. That call goes on once
// the test closes release.
func (r rig) endsUpToTheSeal(t *testing.T, end attempt.Observation) (release chan struct{}) {
	t.Helper()
	held, release := r.jobs.holdNextSeal()
	r.jobs.set("job-1", end, "")
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("no one sealed the exit record")
	}
	return release
}

// A send can be on its way when its attempt ends. One that comes once the exit
// record took the numbers would be in no record, so the pod gets no yes for it, and
// execution-controller is told nothing the record does not have.
func TestASendIsRefusedOnceTheExitRecordTookTheNumbers(t *testing.T) {
	r, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})
	r.keeps(t, sentAt(time.Second))
	release := r.endsUpToTheSeal(t, ended(137))

	assert.False(t, r.owner.KeepTelemetry(firstPod, withCode(sentAt(2*time.Second), 1500*time.Millisecond)))
	close(release)

	exit := r.next(t).Exit
	require.NotNil(t, exit, "nothing is told of a send that was refused")
	assert.Len(t, exit.NodeTelemetry.Queries, 1)
	assert.Zero(t, exit.Telemetry.CodeStartedAt)
}

// Sealing the exit record can fail, and the worker then makes the record again at a
// later check. That one has what the pod sent until then.
func TestASendCountsAgainOnceSealingTheExitRecordFailed(t *testing.T) {
	r, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})
	r.jobs.failSealing(1000)
	release := r.endsUpToTheSeal(t, ended(0))
	last := lastSend(sentAt(2 * time.Second))
	require.False(t, r.owner.KeepTelemetry(firstPod, last))
	close(release)

	kept := false
	for deadline := time.Now().Add(5 * time.Second); !kept && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		kept = r.owner.KeepTelemetry(firstPod, last)
	}
	require.True(t, kept)
	r.jobs.failSealing(0)
	r.jobs.set("job-1", ended(0), "")

	exit := r.nextExit(t)
	assert.Len(t, exit.NodeTelemetry.Queries, 2)
	assert.Equal(t, mainStartedOnTheDB.Add(2*time.Second), exit.Telemetry.RuntimeExitedAt)
}

// The exit record holds the attempt's moments and its final numbers, sealed on
// the Job in the worker's own time. Each time the record goes to
// execution-controller its moments go in continuo's server time.
func TestTheExitRecordHoldsTheNodeTelemetry(t *testing.T) {
	r, told := runningOnMachine(t, attempts.Config{Check: time.Hour, Resend: 50 * time.Millisecond})
	r.keeps(t, used(time.Second, time.Second, 100), sentAt(time.Second), used(2*time.Second, 1500*time.Millisecond, 300),
		lastSend(sentAt(2*time.Second)))
	r.jobs.set("job-1", onMachine(ended(0), "machine-1", workerPlaced), "")

	exit := r.nextExit(t)

	sealed := *r.jobs.job("job-1").sealed
	created := sealed.Telemetry.JobCreatedAt
	assert.WithinDuration(t, told.Telemetry.JobCreatedAt.Add(3*time.Second), created, time.Millisecond)
	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: workerPlaced,
		PodName: "job-1-0", MachineName: "machine-1", MainContainerStartedAt: mainStarted, RuntimeExitedAt: mainStarted.Add(2 * time.Second)}, sealed.Telemetry)
	assert.Equal(t, pkgmodel.NodeTelemetry{CPUTime: new(1500 * time.Millisecond), MemoryPeakBytes: new(int64(300)),
		RuntimeStart: new(2 * time.Second), WarehouseTime: new(2 * time.Second), RuntimeWork: new(2 * time.Second),
		QueryTotals: []pkgmodel.QueryTotals{{Kind: "SELECT", Count: 2, Time: 2 * time.Second}},
		Queries:     []pkgmodel.ListedQuery{{Position: 1, Kind: "SELECT", Time: time.Second}, {Position: 2, Kind: "SELECT", SentAfter: time.Second, Time: time.Second}},
	}, sealed.NodeTelemetry)
	assert.Equal(t, sealed.Sealed().Digest, sealed.Digest, "the digest covers it all")

	want := sealed
	want.Telemetry = attempt.Telemetry{JobCreatedAt: told.Telemetry.JobCreatedAt, PodHasMachineAt: placedOnTheDB,
		PodName: "job-1-0", MachineName: "machine-1", MainContainerStartedAt: mainStartedOnTheDB, RuntimeExitedAt: mainStartedOnTheDB.Add(2 * time.Second)}
	assert.Equal(t, protocol.Exit{Record: want}, exit)
	assert.Equal(t, exit, r.nextExit(t), "sent again until it is stored")
}

// No last send came. The queries of a main container that was killed at once
// are those of every send. When it ended in any other way its telemetry process
// had died before, so the record has no queries: it would show only a part. Nor
// does it say when the node's code started: a moment that divides the runtime's
// time says nothing while nobody knows how that time splits up.
func TestAnAttemptWithoutALastSendKeepsItsQueriesOnlyWhenItWasKilledAtOnce(t *testing.T) {
	gone := attempt.Observation{}
	podGone := attempt.Observation{JobPresent: true, JobFailed: true, JobFailureReason: "DeadlineExceeded"}
	exited := func(code int32) *attempt.Observation {
		o := ended(code)
		o.JobFailed, o.Pods[0].Deleting = false, true
		return &o
	}
	for name, c := range map[string]struct {
		// shown is what a read showed before the attempt ended, nil for nothing new.
		shown   *attempt.Observation
		end     attempt.Observation
		queries int
	}{
		"killed for its memory": {nil, ended(137), 2},
		"the Job is gone":       {nil, gone, 2},
		"the node failed":       {nil, ended(1), 0},
		"the node succeeded":    {nil, ended(0), 0},
		"stopped at the deadline, and no read showed its end":         {nil, podGone, 2},
		"stopped at the deadline, and a read showed SIGTERM ended it": {exited(143), podGone, 0},
		"stopped at the deadline, and a read showed SIGKILL ended it": {exited(137), podGone, 2},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})
			r.keeps(t, used(2*time.Second, time.Second, 300), withCode(sentAt(2*time.Second), 1500*time.Millisecond))
			require.False(t, r.next(t).Progress.Telemetry.CodeStartedAt.IsZero(), "told while the node ran")
			if c.shown != nil {
				r.jobs.set("job-1", *c.shown, "")
				require.Eventually(t, func() bool {
					read, _ := r.live.state("a-1")
					return len(read.Pods) == 1 && read.Pods[0].Main.Terminated
				}, 5*time.Second, time.Millisecond, "the worker read the end")
			}
			r.jobs.set("job-1", c.end, "")

			exit := r.nextExit(t)

			assert.Equal(t, new(time.Second), exit.NodeTelemetry.CPUTime)
			assert.Equal(t, new(int64(300)), exit.NodeTelemetry.MemoryPeakBytes)
			assert.Len(t, exit.NodeTelemetry.Queries, c.queries)
			assert.Equal(t, c.queries > 0, exit.NodeTelemetry.WarehouseTime != nil)
			assert.Equal(t, mainStartedOnTheDB, exit.Telemetry.MainContainerStartedAt)
			assert.Equal(t, c.queries > 0, !exit.Telemetry.CodeStartedAt.IsZero())
		})
	}
}

// The worker keeps what a pod sends in memory alone, so one that restarted has
// lost it. The pod's next send tells all of it again, and so does the last send. From
// a telemetry process that lists only the queries the worker had not taken, the record
// of a main container that is killed at once has no query list: those are only a part.
// A node that ended while no worker ran told nothing again.
func TestARestartedWorkerNeedsAWholeQueryList(t *testing.T) {
	const code = 1500 * time.Millisecond
	for name, c := range map[string]struct {
		taken     []telemetry.Request
		end       attempt.Observation
		cpu       *time.Duration
		breakdown bool
		queries   int
	}{
		"the last send came to the restarted worker": {
			[]telemetry.Request{used(5*time.Second, 4*time.Second, 900), lastSend(withCode(sentAt(5*time.Second), code))},
			ended(0), new(4 * time.Second), true, 5},
		"the node was killed at once after a send with every query": {
			[]telemetry.Request{used(5*time.Second, 4*time.Second, 900), withCode(sentAt(5*time.Second), code)},
			ended(137), new(4 * time.Second), true, 5},
		"the node was killed at once after a send with the queries that ended since": {
			[]telemetry.Request{used(5*time.Second, 4*time.Second, 900), withCode(sentSince(3*time.Second, 5*time.Second), code)},
			ended(137), new(4 * time.Second), true, 0},
		"the node ended while no worker ran": {nil, ended(0), nil, false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			before, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})
			before.keeps(t, used(3*time.Second, 2*time.Second, 300), sentAt(3*time.Second))
			before.stop()
			r := startWith(t, before.jobs, attempts.Config{Check: time.Hour}, attempts.WithClock(threeSecondsAhead()))
			r.keeps(t, c.taken...)
			r.jobs.set("job-1", c.end, "")

			exit := r.nextExit(t)

			assert.Equal(t, c.cpu, exit.NodeTelemetry.CPUTime)
			assert.Equal(t, c.breakdown, exit.NodeTelemetry.WarehouseTime != nil)
			assert.Equal(t, c.breakdown, !exit.Telemetry.CodeStartedAt.IsZero())
			assert.Len(t, exit.NodeTelemetry.Queries, c.queries)
		})
	}
}

// The moments of a sealed record are on the clock of the worker that sealed it.
// Another machine has another clock, and a worker that restarted there tells
// execution-controller the same moments all the same.
func TestASealedRecordTellsTheSameMomentsFromAnotherMachine(t *testing.T) {
	first, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})
	first.keeps(t, used(2*time.Second, time.Second, 300), lastSend(withCode(sentAt(2*time.Second), 500*time.Millisecond)))
	first.jobs.set("job-1", onMachine(ended(0), "machine-1", workerPlaced), "")
	told := first.nextExit(t)
	require.Equal(t, mainStartedOnTheDB.Add(2*time.Second), told.Telemetry.RuntimeExitedAt)
	first.stop()

	var fiveSecondsBehind clock.Gauge
	fiveSecondsBehind.Note(clockAhead(-5 * time.Second))
	second := startWith(t, first.jobs, attempts.Config{Resend: 20 * time.Millisecond}, attempts.WithClock(&fiveSecondsBehind))

	assert.Equal(t, told, second.nextExit(t))
}

// A worker can seal a record before it has measured its clock. It then sends the
// record without its moments, which nobody could place, and with them once it has.
func TestARecordSealedBeforeTheClockWasMeasuredTellsItsMomentsLater(t *testing.T) {
	var gauge clock.Gauge
	r := startWith(t, newFakeJobs(), attempts.Config{Check: time.Hour, Resend: 20 * time.Millisecond}, attempts.WithClock(&gauge))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", onMachine(ended(0), "machine-1", workerPlaced), "")
	assert.Zero(t, r.nextExit(t).Telemetry.PodHasMachineAt)

	gauge.Note(clockAhead(3 * time.Second))

	sent := r.nextExit(t)
	for deadline := time.Now().Add(5 * time.Second); sent.Telemetry.PodHasMachineAt.IsZero() && time.Now().Before(deadline); {
		sent = r.nextExit(t)
	}
	assert.Equal(t, placedOnTheDB, sent.Telemetry.PodHasMachineAt)
}

// A worker that restarted sends the record it finds on a Job with the telemetry
// sealed in it. It needs nothing more of Kubernetes, where the pod may be gone.
func TestARestartedWorkerSendsTheNodeTelemetryOfASealedRecord(t *testing.T) {
	sealed := attempt.Record{Attempt: "a-1", Intent: 1, Ending: pkgmodel.WorkerEndingNone,
		Telemetry: attempt.Telemetry{JobCreatedAt: workerCreated, PodHasMachineAt: workerPlaced, PodName: "job-1-0", MachineName: "machine-1",
			MainContainerStartedAt: mainStarted, CodeStartedAt: mainStarted.Add(time.Second)},
		NodeTelemetry: pkgmodel.NodeTelemetry{CPUTime: new(time.Second), WarehouseTime: new(time.Second),
			Queries: []pkgmodel.ListedQuery{{Position: 1, Kind: "SELECT", Time: time.Second}}}}.Sealed()
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: workerCreated}, sealed: &sealed}
	r := startWith(t, jobs, attempts.Config{Resend: 20 * time.Millisecond}, attempts.WithClock(threeSecondsAhead()))

	want := sealed
	want.Telemetry = attempt.Telemetry{JobCreatedAt: createdOnTheDB, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1",
		MainContainerStartedAt: mainStartedOnTheDB, CodeStartedAt: mainStartedOnTheDB.Add(time.Second)}
	assert.Equal(t, protocol.Exit{Record: want}, r.nextExit(t))
}
