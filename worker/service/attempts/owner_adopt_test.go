package attempts_test

import (
	"context"
	"errors"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// earlierLabels are the labels an execution-controller of an earlier version
// gave the Job of attempt 1 of task t-1.
func earlierLabels() map[string]string {
	return map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "1", "run-id": "r-1"}
}

// claimAdopting is the Claim number of attempt att that names the Job of the
// name an execution-controller of an earlier version created for it.
func claimAdopting(number uint64, att, name string) protocol.Intent {
	in := claim(number, att)
	in.Claim.Adoptable = protocol.AdoptableJob{Name: name,
		Labels: map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "1"}}
	return in
}

// A Claim of an attempt the worker holds no Job of adopts the Job an
// execution-controller of an earlier version created for it, which the Claim
// names: the worker reports the attempt accepted, with the Claim's number as
// the intent it acted on, follows the Job to its end and sends its exit
// record, and the Job counts as the worker's from then on.
func TestAClaimAdoptsTheJobAnEarlierExecutionControllerCreated(t *testing.T) {
	jobs := newFakeJobs()
	jobs.HoldEarlier(t, "job-e", earlierLabels(), 75*time.Minute)
	r := start(t, jobs)

	require.NoError(t, r.owner.Take(context.Background(), claimAdopting(5, "a-1", "job-e")))

	p := r.next(t).Progress
	require.NotNil(t, p)
	assert.Equal(t, "a-1", p.Attempt)
	assert.Equal(t, uint64(5), p.AcceptedIntent)
	assert.Zero(t, jobs.creates, "a Claim starts nothing")
	assert.False(t, jobs.job("job-e").foreign, "the worker holds the Job from now on")

	jobs.set("job-e", ended(0), "done")
	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending)
	assert.Equal(t, uint64(5), rec.Intent)
}

// A Claim whose Job carries other labels, or of which no Job exists, adopts
// nothing: it is answered unknown_attempt, and the other Job stays as it is.
func TestAClaimAdoptsNoJobThatIsNotTheAttempts(t *testing.T) {
	jobs := newFakeJobs()
	other := earlierLabels()
	other["attempt"] = "2"
	jobs.HoldEarlier(t, "job-e", other, 75*time.Minute)
	r := start(t, jobs)

	require.NoError(t, r.owner.Take(context.Background(), claimAdopting(5, "a-1", "job-e")))

	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingUnknownAttempt, rec.Ending)
	assert.True(t, jobs.job("job-e").foreign, "a Job of another attempt is not adopted")
}

// A Claim whose adoption Kubernetes refused for the moment is answered once it
// can adopt the Job, and "done up to" stays below it meanwhile.
func TestAClaimWhoseAdoptionFailedAdoptsAtALaterCheck(t *testing.T) {
	jobs := newFakeJobs()
	jobs.HoldEarlier(t, "job-e", earlierLabels(), 75*time.Minute)
	jobs.failAdopting(errors.New("the server is down"))
	r := start(t, jobs)

	require.NoError(t, r.owner.Take(context.Background(), claimAdopting(5, "a-1", "job-e")))
	r.nothingFor(t, 200*time.Millisecond)
	assert.Equal(t, uint64(4), r.owner.DoneUpTo(), "the Claim is not done while it is unanswered")

	jobs.failAdopting(nil)
	p := r.next(t).Progress
	require.NotNil(t, p)
	assert.Equal(t, uint64(5), p.AcceptedIntent)
}

// A Stop of an attempt whose Claim still waits to adopt its Job, because
// Kubernetes refused the adoption, first adopts the Job, trying until
// Kubernetes lets it, and then stops it: the Stop never misses the Job, which
// would then run on unstopped once the Claim adopted it.
func TestAStopAfterAPendingAdoptionAdoptsTheJobAndStopsIt(t *testing.T) {
	jobs := newFakeJobs()
	jobs.HoldEarlier(t, "job-e", earlierLabels(), 75*time.Minute)
	jobs.failAdopting(errors.New("the server is down"))
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), claimAdopting(5, "a-1", "job-e")))
	r.nothingFor(t, 100*time.Millisecond)

	require.NoError(t, r.owner.Take(context.Background(), stop(6, "a-1")))
	r.nothingFor(t, 100*time.Millisecond)
	assert.False(t, jobs.job("job-e").deleted, "nothing is stopped while the Job cannot be adopted")
	jobs.failAdopting(nil)

	p := r.next(t).Progress
	require.NotNil(t, p)
	assert.Equal(t, uint64(5), p.AcceptedIntent, "the Claim adopted the Job")
	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending)
	assert.True(t, jobs.job("job-e").deleted, "the Stop deleted the adopted Job")
}
