package attempts_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bucketRig is the customer's bucket of these tests behind the worker's own
// bucket logs service, which follows the container logs the reads of jobs
// print.
type bucketRig struct {
	jobs   *fakeJobs
	bucket *logbuckettest.Fake
	copies *bucketlogs.Service
}

func newBucketRig(t *testing.T) bucketRig {
	t.Helper()
	return newBucketRigOn(t, logbuckettest.NewFake())
}

// newBucketRigOn is newBucketRig on bucket, for a test of the service's first
// bucket check: that check runs as soon as the rig starts, and once it passes
// it runs again only after a write fails or when it is asked to, so such a test
// sets up its bucket before the rig.
func newBucketRigOn(t *testing.T, bucket *logbuckettest.Fake) bucketRig {
	t.Helper()
	b := bucketRig{jobs: newFakeJobs(), bucket: bucket}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	b.copies = newCopies(ctx, b.jobs, b.bucket)
	return b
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
	r := startWith(t, b.jobs, attempts.Config{StoreWait: 5 * time.Second}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	log := rowDumpLog()
	r.jobs.set("job-1", ended(1), log)
	rec := r.nextExit(t)

	ours := r.files.logs["a-1"]
	assert.Equal(t, 5, strings.Count(ours, "@acme.de"), "the failed-log copy holds 5 rows")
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
	r := startWith(t, b.jobs, attempts.Config{StoreWait: 5 * time.Second}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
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
	r := startWith(t, b.jobs, attempts.Config{StoreWait: 300 * time.Millisecond}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", ended(0), "done")
	rec := r.nextExit(t)
	assert.Equal(t, "s3://acme-logs/continuo/job-1/a-1/dbt-job.log", rec.CustomerLog)
	assert.False(t, rec.CustomerLogComplete)
}

// While the customer's bucket cannot be written, the worker is not ready: it
// refuses every new Run as not_ready, naming the check and the problem, and
// creates no Job.
func TestARunIsRefusedNotReadyWhileTheBucketCannotBeWritten(t *testing.T) {
	bucket := logbuckettest.NewFake()
	bucket.Break(errors.New("AccessDenied"))
	b := newBucketRigOn(t, bucket)
	require.Eventually(t, func() bool {
		p := b.copies.Problem()
		return p != nil && strings.Contains(p.Error(), "AccessDenied")
	}, 5*time.Second, time.Millisecond, "the first check ran and failed")
	r := startWith(t, b.jobs, attempts.Config{}, attempts.WithLogCopies(b.copies), attempts.WithBucketCheck(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check log_bucket failed: cannot write to s3://acme-logs/continuo: AccessDenied", rec.PlatformText)
	assert.Zero(t, r.jobs.creates)
}

// A failed attempt's failed-log copy is read from the worker's file folder,
// and read from it again after a delivery that broke off: the copy that is
// stored is whole.
func TestAFailedCopyIsReadFromTheDiskAgainAfterAFailedDelivery(t *testing.T) {
	b := newBucketRig(t)
	r := startWith(t, b.jobs, attempts.Config{StoreWait: 10 * time.Second}, attempts.WithLogCopies(b.copies))
	r.files.mu.Lock()
	r.files.failures = 1
	r.files.mu.Unlock()
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", ended(1), rowDumpLog())
	rec := r.nextExit(t)

	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	r.files.mu.Lock()
	defer r.files.mu.Unlock()
	assert.Zero(t, r.files.failures, "the first delivery broke off")
	assert.True(t, strings.HasPrefix(r.files.logs["a-1"], "Running node fct_customers\n"), "the second delivery read the copy from its start")
	assert.True(t, strings.HasSuffix(r.files.logs["a-1"], "… 9,995 more rows like these were cut\nFailure in test not_null_customers_email: Got 10000 results"))
}

// loudLog is about 10 MB of lines of about 1 KB with a run of 10,000 table
// rows inside, then an error and a result block, as a loud failing model of
// the after-split benchmark prints them; 1 MB under the race detector, whose
// regular expressions are many times slower.
func loudLog(model string) string {
	size := 10 << 20
	if raceEnabled {
		size = 1 << 20
	}
	var log strings.Builder
	rows := false
	for i := 0; log.Len() < size; i++ {
		fmt.Fprintf(&log, "%05d %s\n", i, strings.Repeat("shout ", 170))
		if !rows && log.Len() > size/2 {
			rows = true
			for j := range 10000 {
				fmt.Fprintf(&log, "| %d | customer%d@acme.de | DE |\n", 100000+j, j)
			}
		}
	}
	fmt.Fprintf(&log, "Runtime Error in model %s: the shout stopped\n", model)
	log.WriteString(validationresult.SentinelBegin + "\n" + `{"status":"error"}` + "\n" + validationresult.SentinelEnd + "\n")
	return log.String()
}

// A worker that starts while it holds 6 Jobs whose containers printed 10 MB
// each and ended ends all 6, each in one pass over its log: every exit record
// carries its result block, its last lines and its byte total, names the full
// log in the bucket as complete, and goes with its failed-log copy, its row
// dump cut.
func TestARestartedWorkerEndsSixLoudJobs(t *testing.T) {
	b := newBucketRig(t)
	logs := map[string]string{}
	for i := range 6 {
		job, att := fmt.Sprintf("job-%d", i), fmt.Sprintf("a-%d", i)
		logs[att] = loudLog(fmt.Sprintf("loud_model_%d", i))
		b.jobs.jobs[job] = &fakeJob{held: ports.HeldJob{Name: job, Attempt: att, Intent: uint64(i + 1), CreatedAt: time.Now(),
			Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: ended(1), log: logs[att]}
	}
	r := startWith(t, b.jobs, attempts.Config{StoreWait: time.Minute}, attempts.WithLogCopies(b.copies))

	ended := map[string]attempt.Record{}
	for len(ended) < 6 {
		rec := r.nextExit(t).Record
		ended[rec.Attempt] = rec
	}
	for i := range 6 {
		att, job := fmt.Sprintf("a-%d", i), fmt.Sprintf("job-%d", i)
		rec := ended[att]
		assert.Equal(t, `{"status":"error"}`, rec.ResultBlock, att)
		assert.True(t, strings.HasSuffix(rec.LastLines, fmt.Sprintf("\nRuntime Error in model loud_model_%d: the shout stopped", i)), att)
		assert.Equal(t, []attempt.OutputTotal{{Container: "dbt-job", Bytes: uint64(len(logs[att])), Complete: true}}, rec.Output, att)
		assert.Equal(t, "s3://acme-logs/continuo/"+job+"/"+att+"/dbt-job.log", rec.CustomerLog, att)
		assert.True(t, rec.CustomerLogComplete, att)
		assert.Equal(t, "logs/"+att+".log", rec.LogLocation, att)
		r.files.mu.Lock()
		assert.Equal(t, 5, strings.Count(r.files.logs[att], "@acme.de"), "%s: the failed-log copy holds 5 rows", att)
		r.files.mu.Unlock()
		full, _ := b.bucket.Object(job + "/" + att + "/dbt-job.log")
		assert.True(t, full == logs[att], "%s: the bucket holds the full log", att)
	}
}

// A failed attempt hands over its failed-log copy while the customer's bucket
// is still landing the full log: a bucket that does not land it within the
// store wait leaves the delivery its time, and the record says the bucket
// does not hold the full log whole.
func TestAFailedCopyGoesWhileTheBucketIsSlow(t *testing.T) {
	b := newBucketRig(t)
	b.bucket.Stall()
	t.Cleanup(b.bucket.Unstall)
	r := startWith(t, b.jobs, attempts.Config{StoreWait: 500 * time.Millisecond}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", ended(1), "Database Error: boom\n")
	rec := r.nextExit(t)

	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	assert.Equal(t, "Database Error: boom", rec.LastLines)
	assert.False(t, rec.CustomerLogComplete)
}

// A stage-in step that fails before the recipe's main container starts stands for
// the attempt: its log, which no pass follows, is read once, line by line, for
// what became of each input, the record's last lines and byte total, and the
// failed-log copy it hands over.
func TestAFailedStageInStepGivesTheRecordItsLog(t *testing.T) {
	b := newBucketRig(t)
	r := startWith(t, b.jobs, attempts.Config{StoreWait: 5 * time.Second}, attempts.WithLogCopies(b.copies))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	staged := attempt.FileEnd{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}
	log := attempt.StageLine(staged) + "\nstage-in: no connection to the worker's file port opened in 15s\n"
	r.jobs.setInitLog("job-1", recipe.StageInContainer, log)
	r.jobs.set("job-1", endedAfterInit(recipe.StageInContainer, 1), "")
	rec := r.nextExit(t)

	assert.Equal(t, []attempt.FileEnd{staged}, rec.Files)
	assert.Equal(t, strings.TrimSuffix(log, "\n"), rec.LastLines)
	assert.Equal(t, []attempt.OutputTotal{{Container: recipe.StageInContainer, Bytes: uint64(len(log)), Complete: true}}, rec.Output)
	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	r.files.mu.Lock()
	defer r.files.mu.Unlock()
	assert.Equal(t, log, r.files.logs["a-1"])
}
