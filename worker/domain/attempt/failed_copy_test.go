package attempt_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
)

// tableRows is n rows of a printed table, as a Python node or dbt show
// prints them.
func tableRows(n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("| %d | customer%d@acme.de | DE |", 100000+i, i)
	}
	return out
}

// continuo's copy of a failed log keeps the first 5 rows of a run of 10,000
// and one count line in place of the rest, and the error line after them.
func TestTheFailedCopyKeeps5RowsOfARowDumpAndItsErrorLine(t *testing.T) {
	rows := tableRows(10000)
	log := strings.Join(append(append([]string{"Running node fct_customers"}, rows...),
		"Failure in test not_null_customers_email: Got 10000 results"), "\n")

	got := strings.Split(attempt.FailedCopy(log), "\n")

	assert.Equal(t, append(append([]string{"Running node fct_customers"}, rows[:5]...),
		"… 9,995 more rows like these were cut",
		"Failure in test not_null_customers_email: Got 10000 results"), got)
}

// The result block a container printed between the markers stays whole, even
// when it holds many lines of the same shape, so execution-controller reads
// it from continuo's copy as the container printed it.
func TestTheFailedCopyKeepsTheResultBlockWhole(t *testing.T) {
	var block []string
	for i := range 40 {
		block = append(block, fmt.Sprintf(`  "check_%d": "failed",`, i))
	}
	before, after := tableRows(30), tableRows(30)
	log := strings.Join(before, "\n") + "\n" + validationresult.SentinelBegin + "\n{\n" + strings.Join(block, "\n") + "\n}\n" +
		validationresult.SentinelEnd + "\n" + strings.Join(after, "\n")

	got := attempt.FailedCopy(log)

	assert.Contains(t, got, validationresult.SentinelBegin+"\n{\n"+strings.Join(block, "\n")+"\n}\n"+validationresult.SentinelEnd,
		"the block between the markers is the container's own")
	assert.Equal(t, 2, strings.Count(got, "… 25 more rows like these were cut"), "the rows before and after the block are cut")
}

// A log with no row dump is continuo's copy as it is.
func TestTheFailedCopyOfALogWithNoRowDumpIsTheLog(t *testing.T) {
	log := "Running with dbt=1.9.1\nDatabase Error in model fct_orders: division by zero\n"
	assert.Equal(t, log, attempt.FailedCopy(log))
}

// The record says an attempt failed from the facts alone: an ending other
// than none, or a container that decides it with an exit code other than 0,
// or a main container that never ended. The worker decides no meaning: an
// attempt it does not count as failed may still fail in execution-controller
// (a result block that reports a failure, dbt finding nothing to do), and its
// log then lies only in the customer's bucket.
func TestARecordSaysWhetherTheAttemptFailedFromItsFacts(t *testing.T) {
	at := time.Now()
	main := func(exit int32) attempt.ContainerEnd {
		return attempt.ContainerEnd{Name: "dbt-job", Terminated: true, ExitCode: exit, StartedAt: &at, FinishedAt: &at}
	}
	initOf := func(exit int32) attempt.ContainerEnd {
		return attempt.ContainerEnd{Name: "mask-setup", Init: true, Terminated: true, ExitCode: exit, StartedAt: &at, FinishedAt: &at}
	}
	cases := []struct {
		name   string
		rec    attempt.Record
		failed bool
	}{
		{"a main container that exited 0", attempt.Record{Ending: pkgmodel.WorkerEndingNone,
			Containers: []attempt.ContainerEnd{initOf(0), main(0)}}, false},
		{"a main container that exited 1", attempt.Record{Ending: pkgmodel.WorkerEndingNone,
			Containers: []attempt.ContainerEnd{initOf(0), main(1)}}, true},
		{"an init container that exited 1", attempt.Record{Ending: pkgmodel.WorkerEndingNone,
			Containers: []attempt.ContainerEnd{initOf(1), {Name: "dbt-job"}}}, true},
		{"a main container that never ended", attempt.Record{Ending: pkgmodel.WorkerEndingNone,
			Containers: []attempt.ContainerEnd{initOf(0), {Name: "dbt-job", StartedAt: &at}}}, true},
		{"a container killed for its memory", attempt.Record{Ending: pkgmodel.WorkerEndingOutOfMemory,
			Containers: []attempt.ContainerEnd{initOf(0), main(137)}}, true},
		{"an attempt the worker stopped", attempt.Record{Ending: pkgmodel.WorkerEndingStopped,
			Containers: []attempt.ContainerEnd{initOf(0), main(0)}}, true},
		{"a refused Run", attempt.Record{Ending: pkgmodel.WorkerEndingRefused}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.failed, tc.rec.Failed())
		})
	}
}

// Where the customer's copy of the log lies, and whether it is complete, are
// part of what the record says.
func TestTheCustomersCopyIsPartOfTheDigest(t *testing.T) {
	rec := attempt.Record{Attempt: "a-1", Ending: pkgmodel.WorkerEndingNone, CustomerLog: "s3://acme-logs/continuo/job-1/a-1/dbt-job.log",
		CustomerLogComplete: true}
	sealed := rec.Bounded().Sealed()
	assert.Equal(t, rec.CustomerLog, sealed.CustomerLog)

	incomplete := rec
	incomplete.CustomerLogComplete = false
	assert.NotEqual(t, sealed.Digest, incomplete.Sealed().Digest)
	moved := rec
	moved.CustomerLog = "s3://acme-logs/continuo/job-1/a-1/other.log"
	assert.NotEqual(t, sealed.Digest, moved.Sealed().Digest)
}

// The worker reads a failed attempt's result block and last lines from
// continuo's copy of its log, which it cuts once: they are the log's own.
func TestTheFailedCopyGivesTheLogsOwnResultBlockAndLastLines(t *testing.T) {
	rows := tableRows(10000)
	log := strings.Join(append(append([]string{"Running node fct_customers"}, rows...),
		validationresult.SentinelBegin, `{"status": "error", "message": "boom"}`, validationresult.SentinelEnd,
		"Failure in test not_null_customers_email: Got 10000 results"), "\n")
	block, last := attempt.Printed(log)
	copyBlock, copyLast := attempt.Printed(attempt.FailedCopy(log))
	assert.Equal(t, block, copyBlock)
	assert.Equal(t, last, copyLast)
}
