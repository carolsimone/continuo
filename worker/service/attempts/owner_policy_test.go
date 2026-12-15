package attempts_test

import (
	"context"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A Run whose recipe breaks the customer's policy file creates no Job: its
// exit record is refused with policy_refused and the rule's sentence, which
// names the role, the image and the command, the worker's own metric counts
// it, and the local record has its refusal with the rule.
func TestARunThatBreaksThePolicyFileIsRefused(t *testing.T) {
	jobs := newFakeJobs()
	reg := pkgmetrics.New("worker")
	r := startWith(t, jobs, attempts.Config{}, attempts.WithRefusals(workermetrics.New(reg)))
	intent := run(1, "a-1", "job-1")
	intent.Run.Recipe.Containers[0].Command = []string{"dbt-admin", "grant"}
	require.NoError(t, r.owner.Take(context.Background(), intent))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalPolicyRefused, rec.Refusal)
	assert.Equal(t, "refused (policy_refused): role warehouse may not run `dbt-admin grant` in docker.io/acme/sales: container dbt-job",
		rec.PlatformText)
	assert.False(t, jobs.holds("job-1"), "no Job is created")
	assert.Contains(t, scrape(reg), `continuo_worker_refusals_total{component="worker",rule="policy_refused"} 1`+"\n")
	events := r.record.events()
	require.Equal(t, []string{"recipe_received", "recipe_refused"}, eventWords(events))
	assert.Equal(t, "policy_refused", events[1]["rule"])
}

// With no policy file, or one that cannot be read, the worker is not ready:
// every Run is refused not_ready, naming the check and the problem, and
// creates no Job. Once the file reads again, the next Run creates its Job,
// with no restart.
func TestWithNoPolicyFileEveryRunIsRefusedNotReadyUntilTheFileReads(t *testing.T) {
	jobs := newFakeJobs()
	reg := pkgmetrics.New("worker")
	r := startWith(t, jobs, attempts.Config{}, attempts.WithRefusals(workermetrics.New(reg)))
	r.policy.Missing()
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check policy_file failed: the policy file (ConfigMap continuo-worker-policy, key policy.yaml) is missing",
		rec.PlatformText)
	assert.False(t, jobs.holds("job-1"))
	events := r.record.events()
	require.Equal(t, []string{"recipe_received", "recipe_refused"}, eventWords(events))
	assert.Equal(t, "not_ready", events[1]["rule"])

	r.policy.Unreadable(assert.AnError)
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	rec = r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Contains(t, rec.PlatformText, "cannot be read: "+assert.AnError.Error())
	assert.Contains(t, scrape(reg), `continuo_worker_refusals_total{component="worker",rule="not_ready"} 2`+"\n")

	r.policy.Hold(testPolicy())
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-3", "job-3")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run is accepted")
	assert.True(t, jobs.holds("job-3"), "the Job is created")
}

// A Run sent again for a Job the worker follows is answered as before, even
// while the worker has no policy file: the file decides whether a Job is
// created, never the fate of one the worker follows.
func TestARunSentAgainIsAnsweredAsBeforeWithNoPolicyFile(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		StartTimeout: time.Hour, Deadline: time.Hour}, live: attempt.Observation{JobPresent: true}}
	r := start(t, jobs)
	r.policy.Missing()
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run of a Job the worker follows is reported accepted")
	assert.Equal(t, uint64(1), m.Progress.AcceptedIntent)
	for _, e := range r.record.events() {
		assert.NotEqual(t, "recipe_refused", e["event"])
	}
}

// A change of the policy file applies to the next Run, with no restart: a
// file that stops listing the command refuses it.
func TestAChangeOfThePolicyFileAppliesToTheNextRun(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	require.NotNil(t, r.next(t).Progress)

	narrowed, err := policy.New(map[string][]policy.Entry{"warehouse": {{Image: "acme", Commands: [][]string{{"dbt", "test"}}}}})
	require.NoError(t, err)
	r.policy.Hold(narrowed)
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalPolicyRefused, rec.Refusal)
	assert.False(t, jobs.holds("job-2"))
}
