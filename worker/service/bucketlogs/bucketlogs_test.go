package bucketlogs_test

import (
	"context"
	"errors"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	wait = 5 * time.Second
	pod  = "job-1-a"
	// key is where the bucket holds the log of the attempt a-1's container
	// dbt-job, of the Job job-1.
	key = "job-1/a-1/dbt-job.log"
)

// rig is the service over the container logs it follows, the customer's
// bucket, and the worker's two folders of logs: the full logs the bucket
// cannot take yet (spool) and the failed-log copies (failed).
type rig struct {
	logs   *logfollowertest.Fake
	bucket *logbuckettest.Fake
	spool  *spooltest.Fake
	failed *spooltest.Fake
	s      *bucketlogs.Service
}

func newRig(t *testing.T) rig {
	t.Helper()
	return newRigOn(t, spooltest.NewFake())
}

// newRigOn is newRig with failed as the folder of the failed-log copies.
func newRigOn(t *testing.T, failed *spooltest.Fake) rig {
	t.Helper()
	r := rig{logs: logfollowertest.New(), bucket: logbuckettest.NewFake(), spool: spooltest.NewFake(), failed: failed}
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: 50 * time.Millisecond, RetryWait: 20 * time.Millisecond, CheckEvery: 20 * time.Millisecond},
		r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
	return r
}

// run runs the service's loop (the check and the log backups' uploads) until
// the test ends.
func (r rig) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func started(name string) attempt.Container {
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	return attempt.Container{Name: name, StartedAt: &at}
}

func ended(name string, code int32) attempt.Container {
	c := started(name)
	fin := time.Date(2026, 12, 15, 10, 1, 0, 0, time.UTC)
	c.Terminated, c.ExitCode, c.FinishedAt = true, code, &fin
	return c
}

func podWith(inits []attempt.Container, main attempt.Container) attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Name: pod, Inits: inits, Main: main}}}
}

// copied waits for the pass over the container's log, which ended, at most
// half a minute: it answers once the pass is done, and the race detector
// makes a pass many times slower.
func (r rig) copied(t *testing.T, container string) ports.FullLog {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	return r.s.Copied(ctx, "a-1", container)
}

// Each container of the recipe that started lands complete in the bucket
// under <job>/<attempt>/<container>.log, its bytes reaching the upload while
// it still prints, each once however many reads show the container; the
// worker's own stage steps get no copy.
func TestEachStartedContainerLandsWholeInTheBucketAsItPrints(t *testing.T) {
	r := newRig(t)
	ctx := t.Context()
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(ctx, "a-1", "job-1", podWith([]attempt.Container{ended(recipe.StageInContainer, 0)}, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first line\n") }, wait, time.Millisecond,
		"the bytes reach the bucket while the container prints")
	_, done := r.bucket.Object(key)
	assert.False(t, done, "the object lands only once the container ended")

	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(ctx, "a-1", "job-1", podWith([]attempt.Container{ended(recipe.StageInContainer, 0)}, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.Equal(t, "s3://acme-logs/continuo/"+key, full.Location)
	assert.True(t, full.Complete)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "first line\nlast line\n", obj)

	assert.Empty(t, r.copied(t, recipe.StageInContainer).Location, "the stage-in step has no copy")
}

// A followed log that ends before a read shows its container ended is opened
// again past the bytes read, so the copy holds each byte once.
func TestALogThatEndsEarlyIsOpenedAgainPastWhatWasRead(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", "one\ntwo\n")
	r.logs.Cut(pod, "dbt-job", 4)
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\ntwo\n") }, wait, time.Millisecond,
		"the log opened again goes on past the bytes written")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	full := r.copied(t, "dbt-job")
	assert.True(t, full.Complete)
	assert.Equal(t, "one\ntwo", full.Printed.LastLines, "the pass goes on past the bytes read too")
	assert.Equal(t, uint64(len("one\ntwo\n")), full.Printed.Bytes)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "one\ntwo\n", obj)
}

// While the bucket refuses writes, the log is kept whole on the worker's
// disk, the copy is not complete, and the bucket check fails, naming the
// problem; once the bucket takes writes again, the check passes, and the
// log backup goes to the bucket and leaves the file folder.
func TestABucketThatRefusesWritesKeepsTheLogOnDiskUntilItTakesThem(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("AccessDenied"))
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.Equal(t, "s3://acme-logs/continuo/"+key, full.Location)
	assert.False(t, full.Complete, "the bucket holds no copy")
	assert.True(t, r.spool.Holds(key), "the worker's file folder holds it")
	result := r.s.Result()
	assert.Equal(t, model.WorkerCheckLogBucket, result.Check)
	assert.False(t, result.Passed)
	assert.Contains(t, result.Problem, "AccessDenied")
	require.Error(t, r.s.Problem())

	r.bucket.Mend()
	r.run(t)
	require.Eventually(t, func() bool { _, ok := r.bucket.Object(key); return ok }, wait, time.Millisecond)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "first line\nlast line\n", obj)
	require.Eventually(t, func() bool { return !r.spool.Holds(key) && r.s.Problem() == nil }, wait, time.Millisecond)
}

// A person who asks for the checks again gets the bucket check run again at
// once, though it passes: its time moves and the change is signalled.
func TestTheBucketCheckRunsAgainWhenAsked(t *testing.T) {
	r := newRig(t)
	r.run(t)
	require.Eventually(t, func() bool { return r.s.Result().Passed }, wait, time.Millisecond)
	first := r.s.Result().CheckedAt
	drainChanged(r.s)
	r.s.RunAgain()
	require.Eventually(t, func() bool { return r.s.Result().CheckedAt.After(first) }, wait, time.Millisecond)
	assert.True(t, r.s.Result().Passed)
	select {
	case <-r.s.Changed():
	case <-time.After(wait):
		t.Fatal("a check that ran again was not signalled")
	}
}

// drainChanged empties the service's change signal.
func drainChanged(s *bucketlogs.Service) {
	for {
		select {
		case <-s.Changed():
		default:
			return
		}
	}
}

// A bucket that stops taking writes while a container prints: the upload is
// given up and the log is read again from its first byte onto the disk, so
// the copy that reaches the bucket later is whole.
func TestABucketThatFailsMidwayGetsTheWholeLogFromTheDisk(t *testing.T) {
	r := newRig(t)
	r.run(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.Eventually(t, func() bool { return r.spool.Holds(key) }, wait, time.Millisecond)

	r.bucket.Mend()
	require.Eventually(t, func() bool { obj, _ := r.bucket.Object(key); return obj == "first line\nlast line\n" }, wait, time.Millisecond)
}

// A copy kept on the disk that the service's own loop sends to the bucket
// while the record waits for it is complete once it lands: the record does
// not call it incomplete because another upload of it ran.
func TestACopyTheLoopSendsWhileTheRecordWaitsIsComplete(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.Eventually(t, func() bool { return onDisk(r.spool, key) }, wait, time.Millisecond, "the log backup is complete")
	r.bucket.Mend()
	r.run(t)
	for range 20 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		full := r.s.Copied(ctx, "a-1", "dbt-job")
		cancel()
		require.True(t, full.Complete, "the copy lands whole, whichever upload sends it")
	}
}

// onDisk reports whether spool holds a complete copy of key.
func onDisk(spool *spooltest.Fake, key string) bool {
	body, err := spool.Open(key)
	if err != nil {
		return false
	}
	_ = body.Close()
	return true
}

// A log backup a worker left when it stopped goes to the bucket when the
// worker starts again, and leaves the disk.
func TestALogBackupLeftByAStoppedWorkerGoesToTheBucket(t *testing.T) {
	r := newRig(t)
	f, err := r.spool.Create(key)
	require.NoError(t, err)
	_, err = f.Write([]byte("kept while the bucket was down\n"))
	require.NoError(t, err)
	require.NoError(t, f.Complete())
	r.run(t)
	require.Eventually(t, func() bool { obj, _ := r.bucket.Object(key); return obj == "kept while the bucket was down\n" }, wait, time.Millisecond)
	require.Eventually(t, func() bool { return !r.spool.Holds(key) }, wait, time.Millisecond)
}

// The check runs when the service starts; while it fails the worker is not
// ready, and it runs again until it passes. Each change is signalled.
func TestTheCheckRunsAtTheStartAndAgainUntilItPasses(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("NoSuchBucket"))
	r.run(t)
	require.Eventually(t, func() bool {
		p := r.s.Problem()
		return p != nil && p.Error() == "cannot write to s3://acme-logs/continuo: NoSuchBucket"
	}, wait, time.Millisecond)
	select {
	case <-r.s.Changed():
	case <-time.After(wait):
		t.Fatal("the failed check is signalled")
	}
	r.bucket.Mend()
	require.Eventually(t, func() bool { return r.s.Problem() == nil }, wait, time.Millisecond)
	select {
	case <-r.s.Changed():
	case <-time.After(wait):
		t.Fatal("the passed check is signalled")
	}
}

// Copied waits only as long as its context: a container that still prints
// has a copy that is not complete yet.
func TestCopiedWaitsOnlyAsLongAsItsContext(t *testing.T) {
	r := newRig(t)
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	full := r.s.Copied(ctx, "a-1", "dbt-job")
	assert.Equal(t, "s3://acme-logs/continuo/"+key, full.Location)
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
}

// A log that is gone before a read showed its container ended (its pod was
// deleted) lands with what was read, and the copy is not complete.
func TestALogGoneEarlyLandsIncomplete(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.logs.Cut(pod, "dbt-job", len("first line\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.logs.Gone(pod, "dbt-job")
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
	obj, ok := r.bucket.Object(key)
	assert.True(t, ok, "what was read lands")
	assert.True(t, strings.HasPrefix(obj, "first line\n"))
}

// A worker that has not checked its bucket yet is not ready: the check passes
// only once it ran.
func TestTheBucketIsNotReadyBeforeItsFirstCheck(t *testing.T) {
	r := newRig(t)
	require.Error(t, r.s.Problem())
	assert.Contains(t, r.s.Problem().Error(), "not checked yet")
	r.run(t)
	require.Eventually(t, func() bool { return r.s.Problem() == nil }, wait, time.Millisecond)
}

// A log Kubernetes rotated while the copy waited to open it again no longer
// starts as the copy does: the copy ends with what it holds, not complete,
// and never takes the newer file's bytes as the rest of the log.
func TestALogRotatedBeforeItIsOpenedAgainEndsTheCopyIncomplete(t *testing.T) {
	for name, rotated := range map[string]string{"a longer file": "zzzzzz\nnewer lines\n", "a shorter file": "z"} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.logs.Write(pod, "dbt-job", "first\n")
			r.logs.Cut(pod, "dbt-job", len("first\n"))
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
			require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first\n") }, wait, time.Millisecond)
			r.logs.Rotate(pod, "dbt-job", rotated)
			r.logs.Close(pod, "dbt-job")
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
			full := r.copied(t, "dbt-job")
			assert.False(t, full.Complete)
			assert.Equal(t, uint64(len("first\n")), full.Printed.Bytes, "the facts are those of the bytes copied")
			obj, ok := r.bucket.Object(key)
			require.True(t, ok)
			assert.Equal(t, "first\n", obj, "the copy holds no byte of the newer file")
		})
	}
}
