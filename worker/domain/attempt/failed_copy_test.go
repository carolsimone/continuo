package attempt_test

import (
	"fmt"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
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
