package attempts_test

import (
	"context"
	"errors"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An attempt whose container Kubernetes killed at its memory limit ends with a
// sentence that names the Job, the limit and the setting an admin raises it
// with, also in a worker that restarted while the Job ran.
func TestAnAttemptKilledForItsMemoryNamesItsJobItsLimitAndTheSetting(t *testing.T) {
	const want = "the compile Job of project sales was killed at its memory limit of 2Gi; an admin can raise it (worker.projectJobSizes)"
	killed := ended(137)
	killed.Pods[0].Main.Reason, killed.Pods[0].Main.MemoryLimit = "OOMKilled", "2Gi"
	for name, restarts := range map[string]bool{"the worker that created the Job": false, "a restarted worker": true} {
		t.Run(name, func(t *testing.T) {
			jobs := newFakeJobs()
			r := startWith(t, jobs, attempts.Config{})
			intent := run(1, "a-1", "job-1")
			intent.Run.Recipe.Job.SizeGroup = pkgmodel.SizeGroupCompile
			require.NoError(t, r.owner.Take(context.Background(), intent))
			require.NotNil(t, r.next(t).Progress, "the Run is accepted")
			if restarts {
				r.stop()
				r = startWith(t, jobs, attempts.Config{})
			}

			jobs.set("job-1", killed, "")

			rec := r.nextExit(t)
			assert.Equal(t, attempt.Record{Ending: pkgmodel.WorkerEndingOutOfMemory, PlatformText: want},
				attempt.Record{Ending: rec.Ending, PlatformText: rec.PlatformText})
		})
	}
}

// The worker tells the memory limit of the attempt's Job with the first Progress
// of the attempt, so a reader has it while the attempt runs, and seals it in the
// exit record. Kubernetes holds the limit, so a worker that did not create the
// Job tells the same: one that restarted while it ran, one that finds the Job
// when it acts on the Run, and one that adopts it for a Claim.
func TestTheMemoryLimitOfTheJobIsToldFirstAndSealed(t *testing.T) {
	inKubernetes := func(jobs *fakeJobs) {
		j := heldJob("job-1", "a-1", attempt.Observation{JobPresent: true})
		j.held.MemoryLimitBytes = jobs.memoryLimit
		jobs.jobs["job-1"] = j
	}
	for name, begin := range map[string]func(t *testing.T, jobs *fakeJobs) rig{
		"the worker that created the Job": func(t *testing.T, jobs *fakeJobs) rig {
			r := startWith(t, jobs, attempts.Config{})
			require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
			return r
		},
		"a restarted worker": func(t *testing.T, jobs *fakeJobs) rig {
			inKubernetes(jobs)
			return startWith(t, jobs, attempts.Config{}, attempts.WithNow(fiveSecondsLater))
		},
		"a worker that finds the Job of its Run": func(t *testing.T, jobs *fakeJobs) rig {
			r := startWith(t, jobs, attempts.Config{}, attempts.WithNow(fiveSecondsLater))
			jobs.mu.Lock()
			inKubernetes(jobs)
			jobs.mu.Unlock()
			require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
			return r
		},
		"a worker that finds the Job a failed try saved": func(t *testing.T, jobs *fakeJobs) rig {
			jobs.createErr, jobs.savedButErr = errors.New("the API server timed out"), true
			r := startWith(t, jobs, attempts.Config{CreateBackoff: 300 * time.Millisecond})
			soon := run(1, "a-1", "job-1")
			soon.Run.StartBy = time.Now().Add(200 * time.Millisecond)
			require.NoError(t, r.owner.Take(context.Background(), soon))
			return r
		},
		"a worker that adopts the Job for a Claim": func(t *testing.T, jobs *fakeJobs) rig {
			jobs.HoldEarlier(t, "job-1", map[string]string{"app": "dbt-job"}, 75*time.Minute)
			r := startWith(t, jobs, attempts.Config{})
			require.NoError(t, r.owner.Take(context.Background(), protocol.Intent{Number: 1, Epoch: 1, Claim: &protocol.Claim{Attempt: "a-1",
				Adoptable: protocol.AdoptableJob{Name: "job-1", Labels: map[string]string{"app": "dbt-job"}}}}))
			return r
		},
	} {
		t.Run(name, func(t *testing.T) {
			jobs := newLimitedJobs()
			r := begin(t, jobs)

			first := r.next(t).Progress
			require.NotNil(t, first)
			assert.Equal(t, jobstest.MemoryLimitBytes, first.Telemetry.MemoryLimitBytes)

			jobs.set("job-1", ended(0), "")
			assert.Equal(t, jobstest.MemoryLimitBytes, r.nextExit(t).Telemetry.MemoryLimitBytes)
			assert.Equal(t, jobstest.MemoryLimitBytes, jobs.job("job-1").sealed.Telemetry.MemoryLimitBytes)
		})
	}
}
