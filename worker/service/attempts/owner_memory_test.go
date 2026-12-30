package attempts_test

import (
	"context"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/attempts"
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
