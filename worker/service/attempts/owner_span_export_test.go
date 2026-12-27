package attempts_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/spanreceivertest"
	"github.com/carolsimone/continuo/worker/service/spanexport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// exportingTo is an owner's option: node telemetry export, on, that sends to receiver
// until the test ends.
func exportingTo(t *testing.T, receiver *spanreceivertest.Fake) attempts.Option {
	t.Helper()
	export := spanexport.New(spanexport.Config{}, "postgres", receiver, metrics.New(pkgmetrics.New("worker")), slog.New(slog.DiscardHandler))
	go export.Run(t.Context())
	return attempts.WithSpanExport(export)
}

// storedAt is the owner's time in these tests. Its clock is threeSecondsAhead.
var storedAt = time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)

func atStoredAt() time.Time { return storedAt }

// ofTask is the Run in, of the attempt of the task t-<table>.
func ofTask(in protocol.Intent, table string) protocol.Intent {
	in.Run.StartBy = time.Time{}
	in.Run.TaskAttempt = &protocol.TaskAttempt{Tenant: "acme", Project: "sales", Schema: "analytics", Table: table, Run: "r-1", Task: "t-" + table,
		Release: "rel-7", TaskReadyAt: storedAt.Add(-time.Minute), DispatchedAt: storedAt.Add(-50 * time.Second)}
	return in
}

// exported waits until the receiver took the spans of so many attempts, and returns
// what each trace says of its table, and its spans by name.
func exported(t *testing.T, receiver *spanreceivertest.Fake, attempts int) (tables []string, spans []map[string]telemetryexport.Span) {
	t.Helper()
	require.Eventually(t, func() bool { return len(receiver.Took()) >= attempts }, 5*time.Second, time.Millisecond, "the spans were sent")
	for _, trace := range receiver.Took() {
		for _, a := range trace.Attributes {
			if a.Name == nodetelemetry.AttrNodeTable {
				tables = append(tables, a.Value.(string))
			}
		}
		byName := map[string]telemetryexport.Span{}
		for _, s := range trace.Spans {
			byName[s.Name] = s
		}
		spans = append(spans, byName)
	}
	return tables, spans
}

func TestAnAttemptIsExportedOnceWhenItsExitRecordIsStored(t *testing.T) {
	receiver := spanreceivertest.NewFake()
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithClock(threeSecondsAhead()), attempts.WithNow(atStoredAt), exportingTo(t, receiver))
	require.NoError(t, r.owner.Take(context.Background(), ofTask(run(1, "a-1", "job-1"), "fct_orders")))
	require.NotNil(t, r.next(t).Progress)
	r.jobs.set("job-1", ended(0), "")
	sent := r.nextExit(t).Record
	assert.Zero(t, receiver.Asked(), "nothing is sent before execution-controller stored the record")

	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: sent.Digest})
	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: sent.Digest})

	// The Job of no task between two that have one: only those two are sent.
	for _, in := range []protocol.Intent{run(2, "a-2", "job-2"), ofTask(run(3, "a-3", "job-3"), "fct_customers")} {
		require.NoError(t, r.owner.Take(context.Background(), in))
		for { // its Job exists once the owner tells that it took the Run
			if told := r.next(t).Progress; told != nil && told.AcceptedIntent == in.Number {
				break
			}
		}
		r.jobs.set(in.Run.Recipe.Job.Name, ended(0), "")
		r.owner.Stored(protocol.ExitStored{Attempt: r.nextExit(t).Attempt})
	}
	tables, spans := exported(t, receiver, 2)
	assert.Equal(t, []string{"fct_orders", "fct_customers"}, tables)
	assert.Contains(t, spans[0], nodetelemetry.SpanContinuoEnd)
	assert.Equal(t, storedAt, spans[0][nodetelemetry.SpanAttempt].End, "the attempt ends when its record is stored")
	assert.Equal(t, storedAt.Add(-57*time.Second), spans[0][nodetelemetry.SpanAttempt].Start, "a time of run-controller's is on the worker's clock, 3 s ahead")
}

func notedStored(jobs *fakeJobs, name string) bool {
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	return jobs.jobs[name].storedAt != nil
}

// The address the tenant set takes requests and never answers. Attempts go on ending,
// their records are sealed and sent, and their Jobs are noted stored.
func TestAReceiverThatNeverAnswersHoldsUpNoAttempt(t *testing.T) {
	receiver := spanreceivertest.NewFake()
	receiver.Set(spanreceivertest.Hangs)
	r := startWith(t, newFakeJobs(), attempts.Config{JobTTL: time.Hour}, attempts.WithNow(atStoredAt), exportingTo(t, receiver))
	began := time.Now()
	for n, name := range []string{"job-1", "job-2", "job-3"} {
		in := ofTask(run(uint64(n+1), "a-"+name, name), name)
		require.NoError(t, r.owner.Take(context.Background(), in))
		for {
			if told := r.next(t).Progress; told != nil && told.AcceptedIntent == in.Number {
				break
			}
		}
		r.jobs.set(name, ended(0), "")
		r.owner.Stored(protocol.ExitStored{Attempt: r.nextExit(t).Attempt})
		require.Eventually(t, func() bool { return notedStored(r.jobs, name) }, 5*time.Second, time.Millisecond)
		// The export sends on a goroutine of its own: the next attempt starts once the
		// first request waits for its answer.
		require.Eventually(t, func() bool { return receiver.Asked() > 0 }, 5*time.Second, time.Millisecond)
	}
	assert.Less(t, time.Since(began), 5*time.Second, "one request may take 10 seconds")
	assert.Equal(t, 1, receiver.Asked(), "the first request still waits for its answer")
	assert.Empty(t, receiver.Took())
}

// A Run the worker refused has no Job, and is an attempt like any other: it waited,
// and ended when its record was stored.
func TestARefusedRunIsExported(t *testing.T) {
	receiver := spanreceivertest.NewFake()
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithClock(threeSecondsAhead()), attempts.WithNow(atStoredAt), exportingTo(t, receiver))
	refused := ofTask(run(1, "a-1", "job-1"), "fct_orders")
	mainOf(&refused.Run.Recipe).Image = "docker.io/someone/else@" + teamDigest
	require.NoError(t, r.owner.Take(context.Background(), refused))
	rec := r.nextExit(t).Record
	require.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)

	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: rec.Digest})

	tables, spans := exported(t, receiver, 1)
	assert.Equal(t, []string{"fct_orders"}, tables)
	require.Len(t, spans[0], 3)
	wait := spans[0][nodetelemetry.SpanContinuoWait]
	assert.Equal(t, 10*time.Second, wait.Start.Sub(spans[0][nodetelemetry.SpanContinuoLeaseWait].Start))
	assert.Equal(t, storedAt, wait.End)
	assert.Equal(t, storedAt.Add(-47*time.Second), wait.Start)
}

// A worker that restarted finds the exit record on the Job, with whose it is. It
// exports the attempt when the record is stored, and not one whose record was stored
// before the restart, even when a Claim has that record sent again.
func TestARestartedWorkerExportsTheAttemptsItFinds(t *testing.T) {
	receiver := spanreceivertest.NewFake()
	jobs := newFakeJobs()
	stored := storedAt.Add(-time.Second)
	for name, at := range map[string]*time.Time{"waiting": nil, "stored": &stored} {
		sealed := attempt.Record{Attempt: "a-" + name, Intent: 1, Ending: pkgmodel.WorkerEndingNone}.Sealed()
		jobs.jobs[name] = &fakeJob{held: ports.HeldJob{Name: name, Attempt: "a-" + name, Intent: 1,
			Task: ofTask(run(1, "", ""), name).Run.TaskAttempt}, live: ended(0), copied: ended(0), sealed: &sealed, storedAt: at}
	}
	r := startWith(t, jobs, attempts.Config{JobTTL: time.Hour, Resend: 10 * time.Millisecond}, attempts.WithNow(atStoredAt), exportingTo(t, receiver))
	require.NoError(t, r.owner.Take(context.Background(), claim(5, "a-stored")))
	for seen := map[string]bool{}; len(seen) < 2; {
		seen[r.nextExit(t).Attempt] = true
	}

	r.owner.Stored(protocol.ExitStored{Attempt: "a-stored"})
	r.owner.Stored(protocol.ExitStored{Attempt: "a-waiting"})

	tables, _ := exported(t, receiver, 1)
	assert.Equal(t, []string{"waiting"}, tables)
}
