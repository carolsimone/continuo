package attempts_test

import (
	"context"
	"errors"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports/maxjobsizetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maxSource names the key the fake maximum Job size stands for.
const maxSource = "the key maxJobSize of ConfigMap continuo-worker-settings"

// mostMemory is a maximum of bytes of memory and 4 cores for every project.
func mostMemory(bytes int64) pkgmodel.MaxJobSizes {
	return pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{MemoryBytes: bytes, CPUMillicores: 4000}}
}

// asking is the Run of a node that asks for bytes of memory.
func asking(number uint64, att, name string, bytes int64) protocol.Intent {
	in := run(number, att, name)
	in.Run.Recipe.Job.Asked = pkgmodel.JobAmounts{MemoryBytes: bytes}
	return in
}

// A Run whose node asks for more than its project's maximum creates no Job: its
// exit record is refused with job_size_over_maximum, whose sentence names both
// sizes and the setting, and the worker's own metric counts it. Once an admin
// raises the maximum, the next Run of the same size creates its Job, with no
// restart; once they lower it, the next one is refused again.
func TestARunWhoseNodeAsksForMoreThanTheMaximumIsRefusedUntilTheMaximumIsRaised(t *testing.T) {
	jobs := newFakeJobs()
	reg := pkgmetrics.New("worker")
	most := maxjobsizetest.NewFake(maxSource)
	most.Hold(mostMemory(1 << 30))
	r := startWith(t, jobs, attempts.Config{}, attempts.WithRefusals(workermetrics.New(reg)), attempts.WithMaxJobSize(most))
	require.NoError(t, r.owner.Take(context.Background(), asking(1, "a-1", "job-1", 2<<30)))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalJobSizeOverMaximum, rec.Refusal)
	assert.Equal(t, "refused (job_size_over_maximum): the node asks for 2Gi of memory, the maximum for project sales is 1Gi; an admin can raise it (worker.maxJobSize)",
		rec.PlatformText)
	assert.False(t, jobs.holds("job-1"), "no Job is created")
	assert.Contains(t, scrape(reg), `continuo_worker_refusals_total{component="worker",rule="job_size_over_maximum"} 1`+"\n")
	events := r.record.events()
	require.Equal(t, []string{"recipe_received", "recipe_refused"}, eventWords(events))
	assert.Equal(t, "job_size_over_maximum", events[1]["rule"])

	most.Hold(mostMemory(2 << 30))
	require.NoError(t, r.owner.Take(context.Background(), asking(2, "a-2", "job-2", 2<<30)))
	require.NotNil(t, r.next(t).Progress, "the Run is accepted under the raised maximum")
	assert.True(t, jobs.holds("job-2"))

	most.Hold(mostMemory(1 << 30))
	require.NoError(t, r.owner.Take(context.Background(), asking(3, "a-3", "job-3", 2<<30)))
	assert.Equal(t, pkgmodel.WorkerRefusalJobSizeOverMaximum, r.nextExit(t).Refusal)
	assert.False(t, jobs.holds("job-3"))
}

// While the worker cannot tell the maximum Job size it takes no new Run,
// whatever the Run's node asks for: each is refused not_ready, naming the check
// and the problem.
func TestEveryRunIsRefusedNotReadyWhileTheWorkerCannotTellTheMaximum(t *testing.T) {
	jobs := newFakeJobs()
	most := maxjobsizetest.NewFake(maxSource)
	r := startWith(t, jobs, attempts.Config{}, attempts.WithMaxJobSize(most))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check max_job_size failed: the worker cannot tell the maximum Job size "+
		"(the key maxJobSize of ConfigMap continuo-worker-settings): the ConfigMap is missing", rec.PlatformText)

	most.Unreadable(errors.New("default sets no cpu"))
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	rec = r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Contains(t, rec.PlatformText, "default sets no cpu")

	most.Hold(mostMemory(1 << 30))
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-3", "job-3")))
	require.NotNil(t, r.next(t).Progress, "the Run is accepted once the maximum reads")
	assert.True(t, jobs.holds("job-3"))
}
