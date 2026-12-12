package attempts

import (
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
)

// A Job that no container of has started is ended start_timeout once its
// start timeout passed, but only before its deadline: past the deadline
// Kubernetes ends the Job itself, and its ending is the deadline's. A Job the
// worker adopted carries its deadline as its start timeout, and at the
// deadline a live read can find its pods already gone, so it must not be
// judged start_timeout then; it is judged deadline_exceeded once the grace
// past its deadline has passed, as any Job.
func TestTheStartTimeoutIsJudgedOnlyBeforeTheDeadline(t *testing.T) {
	now := time.Date(2026, 12, 12, 19, 0, 0, 0, time.UTC)
	grace := 30 * time.Second
	noPods := attempt.Observation{JobPresent: true}
	for name, c := range map[string]struct {
		startTimeout, deadline, age time.Duration
		ends                        bool
		ending                      pkgmodel.WorkerEnding
	}{
		"its own Job, past its start timeout":         {15 * time.Minute, 75 * time.Minute, 20 * time.Minute, true, pkgmodel.WorkerEndingStartTimeout},
		"its own Job, before its start timeout":       {15 * time.Minute, 75 * time.Minute, 10 * time.Minute, false, ""},
		"an adopted Job, at its deadline":             {2 * time.Minute, 2 * time.Minute, 2*time.Minute + 5*time.Second, false, ""},
		"an adopted Job, past its deadline and grace": {2 * time.Minute, 2 * time.Minute, 2*time.Minute + 31*time.Second, true, pkgmodel.WorkerEndingDeadlineExceeded},
		"its own Job, past its deadline and grace":    {15 * time.Minute, 75 * time.Minute, 76 * time.Minute, true, pkgmodel.WorkerEndingDeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			h := &held{createdAt: now.Add(-c.age), startTimeout: c.startTimeout, deadline: c.deadline}
			j, ends := h.judgement(noPods, now, grace)
			assert.Equal(t, c.ends, ends)
			assert.Equal(t, c.ending, j.Ending)
		})
	}
}

// Kubernetes marks a Job failed for its deadline only once its pods stopped,
// which takes up to their termination grace period (PodStopGrace), so the
// worker waits longer than that past the deadline before it ends the Job
// itself.
func TestTheDeadlineGraceOutlastsThePodsStopGrace(t *testing.T) {
	assert.Greater(t, Config{}.withDefaults().DeadlineGrace, workerprotocol.PodStopGrace)
}
