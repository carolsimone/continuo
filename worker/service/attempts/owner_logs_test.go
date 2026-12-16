package attempts_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bucketRig is the customer's bucket of these tests behind the worker's own
// bucket copy service: the container logs it follows, the bucket and the
// worker's disk.
type bucketRig struct {
	logs   *logfollowertest.Fake
	bucket *logbuckettest.Fake
	copies *bucketlogs.Service
}

func newBucketRig(t *testing.T) bucketRig {
	t.Helper()
	b := bucketRig{logs: logfollowertest.New(), bucket: logbuckettest.NewFake()}
	b.copies = bucketlogs.New(bucketlogs.Config{EndWait: 10 * time.Millisecond, RetryWait: 10 * time.Millisecond, CheckEvery: 10 * time.Millisecond},
		b.logs, b.bucket, spooltest.NewFake(), slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.copies.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return b
}

// print makes the main container of the Job's pod print log and end.
func (b bucketRig) print(log string) {
	b.logs.Write("", "dbt-job", log)
	b.logs.Close("", "dbt-job")
}

// rowDumpLog is a log that prints 10,000 table rows, then the error.
func rowDumpLog() string {
	var rows []string
	for i := range 10000 {
		rows = append(rows, fmt.Sprintf("| %d | customer%d@acme.de | DE |", 100000+i, i))
	}
	return "Running node fct_customers\n" + strings.Join(rows, "\n") + "\nFailure in test not_null_customers_email: Got 10000 results"
}

// A failed attempt hands execution-controller continuo's copy of its log
// before its record goes: 5 rows of the row dump, a count line and the
// error. The record's last lines, the failure message, hold the same cut,
// and it names the full log in the customer's bucket, which holds every row.
func TestAFailedAttemptHandsOverItsCutLogBeforeItsRecord(t *testing.T) {
	b := newBucketRig(t)
	r := startWith(t, newFakeJobs(), attempts.Config{StoreWait: 5 * time.Second}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	log := rowDumpLog()
	b.print(log)
	r.jobs.set("job-1", ended(1), log)
	rec := r.nextExit(t)

	ours := r.files.logs["a-1"]
	assert.Equal(t, attempt.FailedCopy(log), ours)
	assert.Equal(t, 5, strings.Count(ours, "@acme.de"), "continuo's copy holds 5 rows")
	assert.Contains(t, ours, "… 9,995 more rows like these were cut\nFailure in test not_null_customers_email: Got 10000 results")
	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	assert.Equal(t, 5, strings.Count(rec.LastLines, "@acme.de"), "the failure message holds 5 rows (D28)")
	assert.Contains(t, rec.LastLines, "… 9,995 more rows like these were cut\nFailure in test not_null_customers_email")

	assert.Equal(t, "s3://acme-logs/continuo/job-1/a-1/dbt-job.log", rec.CustomerLog)
	assert.True(t, rec.CustomerLogComplete)
	full, _ := b.bucket.Object("job-1/a-1/dbt-job.log")
	assert.Equal(t, log, full, "the customer's bucket holds every row")
}

// A succeeded attempt hands execution-controller no log: its record names
// only the full log in the customer's bucket.
func TestASucceededAttemptHandsOverNoLog(t *testing.T) {
	b := newBucketRig(t)
	r := startWith(t, newFakeJobs(), attempts.Config{StoreWait: 5 * time.Second}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	b.print("1 of 1 OK created sql table model sales.fct_orders\n")
	r.jobs.set("job-1", ended(0), "1 of 1 OK created sql table model sales.fct_orders")
	rec := r.nextExit(t)

	assert.NotContains(t, r.files.logs, "a-1", "no log goes to execution-controller")
	assert.Empty(t, rec.LogLocation)
	assert.Equal(t, "s3://acme-logs/continuo/job-1/a-1/dbt-job.log", rec.CustomerLog)
	assert.True(t, rec.CustomerLogComplete)
	assert.Contains(t, rec.LastLines, "OK created sql table", "the record still carries the last lines")
}

// A copy the bucket does not hold whole within the store wait goes as not
// complete: the record never waits longer (K26).
func TestACopyNotCompleteInTimeGoesAsIncomplete(t *testing.T) {
	b := newBucketRig(t)
	b.bucket.Break(errors.New("SlowDown"))
	r := startWith(t, newFakeJobs(), attempts.Config{StoreWait: 300 * time.Millisecond}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	b.print("done\n")
	r.jobs.set("job-1", ended(0), "done")
	rec := r.nextExit(t)
	assert.Equal(t, "s3://acme-logs/continuo/job-1/a-1/dbt-job.log", rec.CustomerLog)
	assert.False(t, rec.CustomerLogComplete)
}

// While the customer's bucket cannot be written, the worker is not ready: it
// refuses every new Run as not_ready, naming the check and the problem, and
// creates no Job.
func TestARunIsRefusedNotReadyWhileTheBucketCannotBeWritten(t *testing.T) {
	b := newBucketRig(t)
	b.bucket.Break(errors.New("AccessDenied"))
	require.Eventually(t, func() bool {
		p := b.copies.Problem()
		return p != nil && strings.Contains(p.Error(), "AccessDenied")
	}, 5*time.Second, time.Millisecond, "the first check ran and failed")
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithLogCopies(b.copies), attempts.WithBucketCheck(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check log_bucket failed: cannot write to s3://acme-logs/continuo: AccessDenied", rec.PlatformText)
	assert.Zero(t, r.jobs.creates)
}
