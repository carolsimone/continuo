package attempt_test

import (
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
)

// deleting is p once Kubernetes started deleting it.
func deleting(p attempt.Pod) attempt.Pod {
	p.Deleting = true
	return p
}

// An attempt ends once its one pod succeeded, without waiting for the Job's
// Complete condition, which the Job controller sets about a second later: a
// Job never runs another pod after one succeeded. A pod that failed waits for
// the Job's own condition, whose reason tells a Job its deadline ended from a
// container that failed by itself, and so does a pod that succeeded while
// being deleted: the Job controller deletes the pod at the Job's deadline,
// and a container that exits 0 on SIGTERM leaves it succeeded. A pod that
// succeeded on its own is a success, though the Job controller, which checks
// the deadline before the completion, may mark the Job DeadlineExceeded
// before the worker reads it. A pod that still runs, and a Job with no pod
// yet that has not finished, have not ended.
func TestAnAttemptEndsOnceItsPodSucceededOrItsJobFinished(t *testing.T) {
	at := time.Now()
	pod := func(phase string, exit int32, terminated bool) attempt.Pod {
		return attempt.Pod{Phase: phase, Main: attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: terminated,
			ExitCode: exit, FinishedAt: &at}}
	}
	for name, c := range map[string]struct {
		obs    attempt.Observation
		ended  bool
		ending pkgmodel.WorkerEnding
	}{
		"its pod succeeded, the Job not complete yet": {obs: attempt.Observation{JobPresent: true,
			Pods: []attempt.Pod{pod(attempt.PhaseSucceeded, 0, true)}}, ended: true, ending: pkgmodel.WorkerEndingNone},
		"its pod failed, the Job not failed yet": {obs: attempt.Observation{JobPresent: true,
			Pods: []attempt.Pod{pod(attempt.PhaseFailed, 143, true)}}},
		"its pod failed and the Job's deadline ended it": {obs: attempt.Observation{JobPresent: true, JobFailed: true,
			JobFailureReason: "DeadlineExceeded", Pods: []attempt.Pod{pod(attempt.PhaseFailed, 143, true)}},
			ended: true, ending: pkgmodel.WorkerEndingDeadlineExceeded},
		"its pod failed and the Job failed": {obs: attempt.Observation{JobPresent: true, JobFailed: true,
			JobFailureReason: "BackoffLimitExceeded", Pods: []attempt.Pod{pod(attempt.PhaseFailed, 1, true)}},
			ended: true, ending: pkgmodel.WorkerEndingNone},
		"its pod succeeded while being deleted, the Job not failed yet": {obs: attempt.Observation{JobPresent: true,
			Pods: []attempt.Pod{deleting(pod(attempt.PhaseSucceeded, 0, true))}}},
		"its pod succeeded on its own, then the Job controller marked the deadline": {obs: attempt.Observation{JobPresent: true,
			JobFailed: true, JobFailureReason: "DeadlineExceeded", Pods: []attempt.Pod{pod(attempt.PhaseSucceeded, 0, true)}},
			ended: true, ending: pkgmodel.WorkerEndingNone},
		"its pod succeeded while being deleted at the Job's deadline": {obs: attempt.Observation{JobPresent: true, JobFailed: true,
			JobFailureReason: "DeadlineExceeded", Pods: []attempt.Pod{deleting(pod(attempt.PhaseSucceeded, 0, true))}},
			ended: true, ending: pkgmodel.WorkerEndingDeadlineExceeded},
		"its pod runs":           {obs: attempt.Observation{JobPresent: true, Pods: []attempt.Pod{pod("Running", 0, false)}}},
		"its Job has no pod yet": {obs: attempt.Observation{JobPresent: true}},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, c.ended, c.obs.Ended())
			if c.ended {
				ending, _ := c.obs.Ending(nil, jobsize.Key{})
				assert.Equal(t, c.ending, ending)
			}
		})
	}
}
