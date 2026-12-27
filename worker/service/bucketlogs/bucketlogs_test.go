package bucketlogs_test

import (
	"bytes"
	"context"
	"errors"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"io"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/validationresult"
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

// manyLines is over 4 KiB of a log: a rotated log's newest file that holds
// them is long enough to show that the copy goes to the log's end.
var manyLines = strings.Repeat("one more line\n", 400)

// rig is the service over the container logs it follows, the customer's
// bucket, and the worker's two folders of logs: the log backups (spool) and
// the failed-log copies (failed); logged holds what the service logged.
type rig struct {
	logs   *logfollowertest.Fake
	bucket *logbuckettest.Fake
	spool  *spooltest.Fake
	failed *spooltest.Fake
	logged *lockedBuffer
	s      *bucketlogs.Service
}

func newRig(t *testing.T) rig {
	t.Helper()
	return newRigWith(t, spooltest.NewFake(), spooltest.NewFake())
}

// newRigOn is newRig with failed as the folder of the failed-log copies.
func newRigOn(t *testing.T, failed *spooltest.Fake) rig {
	t.Helper()
	return newRigWith(t, spooltest.NewFake(), failed)
}

// newRigWith is newRig with spool as the folder of the log backups and failed
// as the folder of the failed-log copies.
func newRigWith(t *testing.T, spool, failed *spooltest.Fake) rig {
	t.Helper()
	r := rig{logs: logfollowertest.New(), bucket: logbuckettest.NewFake(), spool: spool, failed: failed, logged: &lockedBuffer{}}
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: 50 * time.Millisecond, RetryWait: 20 * time.Millisecond, CheckEvery: 20 * time.Millisecond},
		r.logs, r.bucket, r.spool, r.failed, slog.New(slog.NewTextHandler(r.logged, nil)))
	return r
}

// lockedBuffer is a buffer the service's goroutines log into at once.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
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

// passed waits for the pass over the container's log to end, at most half a
// minute, and returns what it found.
func (r rig) passed(t *testing.T, container string) ports.FullLog {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	return r.s.Passed(ctx, "a-1", container)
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

// The follow writes each log into its log backup in the worker's file folder
// too, as the container prints it, and the log backup is deleted once the
// bucket landed the log.
func TestALogTheBucketTakesLeavesNoLogBackup(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	assert.True(t, r.spool.Holds(key), "the file folder holds the log's log backup while the container prints")

	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	assert.True(t, r.copied(t, "dbt-job").Complete)
	assert.False(t, r.spool.Holds(key), "no log backup is left")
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

// While the bucket refuses writes, the log is kept whole in its log backup
// in the worker's file folder, the copy is not complete, and the bucket check
// fails, naming the problem; once the bucket takes writes again, the check
// passes, and the log backup goes to the bucket and leaves the file folder.
func TestABucketThatRefusesWritesKeepsTheLogInItsLogBackupUntilItTakesThem(t *testing.T) {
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

// A bucket that refuses a write while a container prints: the upload is given
// up, and the follow goes on into the log's log backup, which already holds
// every byte read before the refusal. The log rotates after the refusal, so a
// read opened again would get only the newest file: the bucket that takes the
// log backup later holds the bytes before the rotation, so no second read
// took place, and the log is complete, its facts those of the one pass.
func TestABucketThatRefusesAWriteMidwayGetsTheWholeLogFromItsLogBackup(t *testing.T) {
	r := newRig(t)
	r.run(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", manyLines)
	require.Eventually(t, func() bool { return r.s.Problem() != nil }, wait, time.Millisecond, "the bucket refused the write")
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	require.Eventually(t, func() bool { return backupComplete(r.spool, key) }, wait, time.Millisecond, "the log backup is complete")

	r.bucket.Mend()
	full := r.copied(t, "dbt-job")
	whole := "first line\n" + manyLines + "last line\n"
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, whole, obj)
	assert.True(t, full.Complete)
	assert.True(t, full.ReadToEnd)
	assert.Equal(t, uint64(len(whole)), full.Printed.Bytes)
	assert.True(t, strings.HasSuffix(full.Printed.LastLines, "one more line\nlast line"))
	assert.Equal(t, whole, r.failedCopy(t, "dbt-job"))
	require.Eventually(t, func() bool { return !r.spool.Holds(key) }, wait, time.Millisecond, "the log backup leaves the file folder")
}

// A log read whole whose landing the bucket refuses goes to the bucket from
// its log backup, though Kubernetes rotated it and its newest file is empty:
// the bucket holds the whole log, complete.
func TestALogTheBucketRefusesToLandGoesWholeFromItsLogBackup(t *testing.T) {
	r := newRig(t)
	r.bucket.Stall()
	r.logs.Write(pod, "dbt-job", "first line\nlast line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.True(t, r.passed(t, "dbt-job").ReadToEnd, "the follow read the log whole")
	r.logs.Rotate(pod, "dbt-job")
	r.bucket.Break(errors.New("InternalError"))
	r.bucket.Unstall()
	require.Eventually(t, func() bool { return backupComplete(r.spool, key) }, wait, time.Millisecond, "the log backup is complete")

	r.bucket.Mend()
	full := r.copied(t, "dbt-job")
	assert.True(t, full.Complete)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "first line\nlast line\n", obj)
	assert.False(t, r.spool.Holds(key), "the log backup leaves the file folder")
}

// A log backup that the service's own loop sends to the bucket while the
// record waits for it is complete once it lands: the record does
// not call it incomplete because another upload of it ran.
func TestACopyTheLoopSendsWhileTheRecordWaitsIsComplete(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.Eventually(t, func() bool { return backupComplete(r.spool, key) }, wait, time.Millisecond, "the log backup is complete")
	r.bucket.Mend()
	r.run(t)
	for range 20 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		full := r.s.Copied(ctx, "a-1", "dbt-job")
		cancel()
		require.True(t, full.Complete, "the copy lands whole, whichever upload sends it")
	}
}

// backupComplete reports whether spool holds a complete log backup of key.
func backupComplete(spool *spooltest.Fake, key string) bool {
	body, err := spool.Open(key)
	if err != nil {
		return false
	}
	_ = body.Close()
	return true
}

// A follow that starts before the service's loop does keeps its log backup:
// the half-written log backups a worker that stopped left are deleted before
// any follow of this worker starts, never one a follow of this worker writes.
func TestAFollowThatStartsBeforeTheLoopKeepsItsLogBackup(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.spool.Holds(key) }, wait, time.Millisecond, "the follow writes its log backup")
	r.run(t)
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.Eventually(t, func() bool { return backupComplete(r.spool, key) }, wait, time.Millisecond, "the log backup is complete")

	r.bucket.Mend()
	assert.True(t, r.copied(t, "dbt-job").Complete)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "first line\nlast line\n", obj)
}

// A complete log backup a worker left when it stopped, which goes to the
// bucket while a follow of the restarted worker writes the same log's new log
// backup, leaves that new log backup: the follow's log, which the bucket then
// refuses, goes to the bucket whole from it.
func TestALogBackupLeftByAStoppedWorkerLeavesTheNewFollowsLogBackup(t *testing.T) {
	spool := spooltest.NewFake()
	f, err := spool.Create(key)
	require.NoError(t, err)
	_, err = f.Write([]byte("old copy\n"))
	require.NoError(t, err)
	require.NoError(t, f.Complete())
	r := newRigWith(t, spool, spooltest.NewFake())
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.run(t)
	require.Eventually(t, func() bool { obj, _ := r.bucket.Object(key); return obj == "old copy\n" }, wait, time.Millisecond,
		"the old log backup lands")
	require.Eventually(t, func() bool { return !backupComplete(spool, key) }, wait, time.Millisecond, "and leaves the file folder")

	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.Eventually(t, func() bool { return backupComplete(spool, key) }, wait, time.Millisecond, "the new log backup is complete")
	r.bucket.Mend()
	assert.True(t, r.copied(t, "dbt-job").Complete)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "first line\nlast line\n", obj)
}

// A follow whose log backup completes while the bucket still takes the old
// log backup of the same log, which a worker that stopped left, keeps its
// own: the bucket then gets the follow's log whole, and the old upload's end
// deletes no log backup but its own.
func TestALogBackupThatCompletesWhileAnOldOneUploadsIsKept(t *testing.T) {
	const old, whole = "old copy\n", "first line\nnext line\nlast line\n"
	spool := spooltest.NewFake()
	f, err := spool.Create(key)
	require.NoError(t, err)
	_, err = f.Write([]byte(old))
	require.NoError(t, err)
	require.NoError(t, f.Complete())
	r := newRigWith(t, spool, spooltest.NewFake())
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "next line\n")
	require.Eventually(t, func() bool { p := r.s.Problem(); return p != nil && strings.Contains(p.Error(), "SlowDown") }, wait, time.Millisecond,
		"the bucket refused the follow")

	r.bucket.Mend()
	r.bucket.Stall()
	r.run(t)
	t.Cleanup(r.bucket.Unstall)
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len(old) }, wait, time.Millisecond,
		"the old log backup is on its way to the bucket")
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.Eventually(t, func() bool { b, _ := spool.Open(key); return b != nil && readString(b) == whole }, wait, time.Millisecond,
		"the follow's log backup completes")
	r.bucket.Unstall()

	require.Eventually(t, func() bool { obj, _ := r.bucket.Object(key); return obj == whole }, wait, time.Millisecond,
		"the bucket gets the follow's log")
	assert.True(t, r.copied(t, "dbt-job").Complete)
	require.Eventually(t, func() bool { return !spool.Holds(key) }, wait, time.Millisecond)
}

// readString reads r whole and closes it.
func readString(r io.ReadCloser) string {
	defer func() { _ = r.Close() }()
	data, _ := io.ReadAll(r)
	return string(data)
}

// A worker that stops while it follows a log the bucket refused discards the
// log's half-written log backup: the worker that starts again follows the
// log from its first byte.
func TestAWorkerThatStopsDiscardsTheLogBackupOfALogNotReadWhole(t *testing.T) {
	r := newRig(t)
	stopping, stop := context.WithCancel(t.Context())
	defer stop()
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(stopping, "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.spool.Holds(key) }, wait, time.Millisecond, "the follow writes its log backup")
	stop()
	require.Eventually(t, func() bool { return !r.spool.Holds(key) }, wait, time.Millisecond, "the log backup is discarded")
}

// A worker that stops once the bucket refused to land a log it read whole
// keeps the log's log backup, complete, which the worker that starts again
// sends to the bucket.
func TestAWorkerThatStopsKeepsTheLogBackupOfALogReadWhole(t *testing.T) {
	r := newRig(t)
	stopping, stop := context.WithCancel(t.Context())
	defer stop()
	r.bucket.Stall()
	r.logs.Write(pod, "dbt-job", "first line\nlast line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(stopping, "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	require.True(t, r.passed(t, "dbt-job").ReadToEnd, "the follow read the log whole")
	r.bucket.Break(errors.New("InternalError"))
	stop()
	r.bucket.Unstall()
	require.Eventually(t, func() bool { return backupComplete(r.spool, key) }, wait, time.Millisecond, "the log backup is kept")

	again := newRigWith(t, r.spool, spooltest.NewFake())
	again.run(t)
	require.Eventually(t, func() bool { obj, _ := again.bucket.Object(key); return obj == "first line\nlast line\n" }, wait, time.Millisecond)
}

// A complete log backup a worker left when it stopped goes to the bucket when
// the worker starts again, and leaves the file folder; a half-written one is
// deleted.
func TestALogBackupLeftByAStoppedWorkerGoesToTheBucket(t *testing.T) {
	spool := spooltest.NewFake()
	f, err := spool.Create(key)
	require.NoError(t, err)
	_, err = f.Write([]byte("kept while the bucket was down\n"))
	require.NoError(t, err)
	require.NoError(t, f.Complete())
	const half = "job-2/a-2/dbt-job.log"
	h, err := spool.Create(half)
	require.NoError(t, err)
	_, err = h.Write([]byte("written while the worker stopped\n"))
	require.NoError(t, err)

	r := newRigWith(t, spool, spooltest.NewFake())
	assert.False(t, spool.Holds(half), "a half-written log backup is deleted when the worker starts")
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
			r.logs.Rotate(pod, "dbt-job")
			r.logs.Write(pod, "dbt-job", rotated)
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

// printed is the log of a failed container: two lines, a result block, and a
// last line that ends in no line break.
const printed = "one\ntwo\n" + validationresult.SentinelBegin + "\n{}\n" + validationresult.SentinelEnd + "\nthree"

// landsPrintedWhole checks that the bucket holds printed, complete, and that
// the facts of the pass are those of printed.
func (r rig) landsPrintedWhole(t *testing.T) {
	t.Helper()
	full := r.copied(t, "dbt-job")
	assert.True(t, full.Complete)
	assert.True(t, full.ReadToEnd)
	assert.Equal(t, attempt.Printed{ResultBlock: "{}", LastLines: "one\ntwo\n\nthree", Bytes: uint64(len(printed))}, full.Printed)
	obj, ok := r.bucket.Object(key)
	require.True(t, ok)
	assert.Equal(t, printed, obj)
}

// A follow Kubernetes cuts while the container runs is opened again past the
// bytes read: the bucket holds the whole log, complete, and the facts are
// those of the whole log, whatever the container had printed at the cut.
func TestAFollowCutWhileTheContainerRunsLeavesTheLogWhole(t *testing.T) {
	for name, before := range map[string]int{"nothing printed": 0, "whole lines": len("one\ntwo\n"), "the start of a line": len("one\ntw")} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.logs.Write(pod, "dbt-job", printed[:before])
			r.logs.CutFollows(pod, "dbt-job", 1)
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
			require.Eventually(t, func() bool { return r.logs.CutsLeft(pod, "dbt-job") == 0 }, wait, time.Millisecond, "the follow is cut")
			r.logs.Write(pod, "dbt-job", printed[before:])
			r.logs.Close(pod, "dbt-job")
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
			r.landsPrintedWhole(t)
		})
	}
}

// While Kubernetes cuts every follow of a container that runs, each follow
// brings what was printed since, and the rest is read without a follow once a
// read shows the container ended: the bucket holds the whole log, complete.
func TestALogEveryFollowOfWhichIsCutLandsWholeOnceItsContainerEnded(t *testing.T) {
	r := newRig(t)
	r.logs.CutFollows(pod, "dbt-job", math.MaxInt)
	r.logs.Write(pod, "dbt-job", printed[:len("one\ntw")])
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\n") }, wait, time.Millisecond)
	r.logs.Write(pod, "dbt-job", printed[len("one\ntw"):len("one\ntwo\n")])
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\ntwo\n") }, wait, time.Millisecond,
		"a later follow brings the next line")
	r.logs.Write(pod, "dbt-job", printed[len("one\ntwo\n"):])
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.landsPrintedWhole(t)
}

// A copy whose follow was cut waits no longer than for the read that shows
// its container ended: an attempt's end does not wait EndWait for the log.
func TestACutFollowIsReadAgainAtOnceWhenItsContainerEnds(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: time.Hour}, r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
	r.logs.CutFollows(pod, "dbt-job", math.MaxInt)
	r.logs.Write(pod, "dbt-job", printed)
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len(printed)-len("three") }, wait, time.Millisecond,
		"the cut follow brings every whole line")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.landsPrintedWhole(t)
}

// A log opened again whose connection drops inside the bytes compared with the
// copy is opened once more: a read that breaks is no sign of a rotated log.
func TestAReopenedLogThatBreaksIsNoRotatedLog(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", "one\ntwo\n")
	r.logs.CutFollows(pod, "dbt-job", 1)
	r.logs.BreakFollow(pod, "dbt-job", len("one\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return !r.logs.BreakLeft(pod, "dbt-job") }, wait, time.Millisecond, "the log opened again breaks")
	r.logs.Write(pod, "dbt-job", "three\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.True(t, full.Complete)
	obj, ok := r.bucket.Object(key)
	require.True(t, ok)
	assert.Equal(t, "one\ntwo\nthree\n", obj)
}

// A log Kubernetes rotated after it cut the follow no longer starts as the
// copy does: the copy ends with what it holds, not complete.
func TestALogRotatedAfterItsFollowWasCutEndsTheCopyIncomplete(t *testing.T) {
	r := newRig(t)
	r.logs.CutFollows(pod, "dbt-job", math.MaxInt)
	r.logs.Write(pod, "dbt-job", "first\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first\n") }, wait, time.Millisecond)
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", "newer lines\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	obj, ok := r.bucket.Object(key)
	require.True(t, ok)
	assert.Equal(t, "first\n", obj, "the copy holds no byte of the newer file")
}

// A follow that ends early once a read already showed its container ended
// says nothing of the log's end either: the log is read again, and the
// bucket holds the whole log, complete.
func TestAFollowThatEndsEarlyAfterItsContainerEndedLeavesTheLogWhole(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", printed[:len("one\n")])
	r.logs.Cut(pod, "dbt-job", len("one\ntwo\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\n") }, wait, time.Millisecond)
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	// The follow brings the rest only now, and ends inside it.
	r.logs.Write(pod, "dbt-job", printed[len("one\n"):])
	r.logs.Close(pod, "dbt-job")
	r.landsPrintedWhole(t)
}

// A log Kubernetes rotated while a follow read it lands whole, complete,
// whether the follow or the read that shows the container ended comes first:
// the newest file, all Kubernetes still serves, holds the copy's last bytes.
func TestARotatedLogAFollowReadToItsEndLandsWhole(t *testing.T) {
	for name, followEndsFirst := range map[string]bool{"the follow ends first": true, "the container's end is seen first": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.s = bucketlogs.New(bucketlogs.Config{EndWait: time.Hour}, r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
			r.logs.Write(pod, "dbt-job", "first line\n")
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
			require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first line\n") }, wait, time.Millisecond)
			r.logs.Rotate(pod, "dbt-job")
			r.logs.Write(pod, "dbt-job", manyLines+"last line\n")
			require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first line\n"+manyLines+"last line\n") }, wait, time.Millisecond)
			if followEndsFirst {
				r.logs.Close(pod, "dbt-job")
				time.Sleep(10 * time.Millisecond) // the follow ends
			}
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
			r.logs.Close(pod, "dbt-job")
			full := r.copied(t, "dbt-job")
			assert.True(t, full.Complete)
			assert.True(t, full.ReadToEnd)
			obj, _ := r.bucket.Object(key)
			assert.Equal(t, "first line\n"+manyLines+"last line\n", obj)
		})
	}
}

// A follow Kubernetes cut may have missed bytes a rotation then moved away:
// an empty newest file proves nothing, and the copy is not complete.
func TestALogRotatedEmptyAfterItsFollowWasCutIsNotComplete(t *testing.T) {
	r := newRig(t)
	r.logs.CutFollows(pod, "dbt-job", math.MaxInt)
	r.logs.Write(pod, "dbt-job", "first\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first\n") }, wait, time.Millisecond)
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
}

// A log that is gone before the read that would show its end, though its
// container ended, lands with what the follow read, and is not complete.
func TestALogGoneBeforeItsLastReadLandsIncomplete(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first line\n") }, wait, time.Millisecond)
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 143)))
	r.logs.Gone(pod, "dbt-job")
	r.logs.Close(pod, "dbt-job")
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
	obj, ok := r.bucket.Object(key)
	require.True(t, ok, "what was read lands")
	assert.Equal(t, "first line\n", obj)
}

// A follow that ended early may have missed bytes a rotation then moved away,
// and an empty newest file proves nothing: the copy is not complete.
func TestALogRotatedEmptyAfterItsFollowEndedEarlyIsNotComplete(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: time.Hour}, r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
	r.logs.Write(pod, "dbt-job", "first\n")
	r.logs.Cut(pod, "dbt-job", len("first\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first\n") }, wait, time.Millisecond)
	r.logs.Write(pod, "dbt-job", "missed\n")
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
}

// A last read that breaks is tried again, and the log lands whole.
func TestALastReadThatBreaksIsTriedAgain(t *testing.T) {
	r := newRig(t)
	r.logs.BreakReads(pod, "dbt-job", len("one\ntwo\n="), 1)
	r.logs.Write(pod, "dbt-job", printed)
	r.logs.Cut(pod, "dbt-job", len("one\ntwo\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.landsPrintedWhole(t)
}

// A last read that goes on failing is given up after LastReadWait: the pass
// ends with the facts of what was read, so the attempt's record has them, and
// the copy is not complete.
func TestALastReadThatGoesOnFailingLeavesTheFactsOfWhatWasRead(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: 5 * time.Millisecond, LastReadWait: 50 * time.Millisecond}, r.logs, r.bucket, r.spool,
		r.failed, slog.New(slog.DiscardHandler))
	r.logs.BreakReads(pod, "dbt-job", len("on"), math.MaxInt)
	r.logs.Write(pod, "dbt-job", printed)
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len(printed) }, wait, time.Millisecond)
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.logs.Close(pod, "dbt-job")
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
	assert.Equal(t, attempt.Printed{ResultBlock: "{}", LastLines: "one\ntwo\n\nthree", Bytes: uint64(len(printed))}, full.Printed)
	obj, ok := r.bucket.Object(key)
	require.True(t, ok, "what was read lands")
	assert.Equal(t, printed, obj)
}

// A newest file too short to tell apart from what a follow missed is no proof
// that the copy holds the log: here the follow missed a line, and the newest
// file holds an empty line, as the copy's end does.
func TestAShortNewestFileThatReadsAsTheCopysEndIsNotComplete(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: time.Hour}, r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
	r.logs.Write(pod, "dbt-job", "one\n\n")
	r.logs.Cut(pod, "dbt-job", len("one\n\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\n\n") }, wait, time.Millisecond)
	r.logs.Write(pod, "dbt-job", "missed\n")
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", "\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
}

// A last read that ends before what the copy holds looks like a rotated log;
// the log is read once more before the copy takes it for one.
func TestALastReadThatEndsBeforeWhatWasReadIsReadAgain(t *testing.T) {
	r := newRig(t)
	r.logs.CutReads(pod, "dbt-job", len("on"))
	r.logs.Write(pod, "dbt-job", printed)
	r.logs.Cut(pod, "dbt-job", len("one\ntwo\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\ntwo\n") }, wait, time.Millisecond)
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.landsPrintedWhole(t)
}

// So does a follow opened again that ends before what the copy holds, and the
// log is followed once more.
func TestAReopenedFollowThatEndsBeforeWhatWasReadIsFollowedAgain(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: 200 * time.Millisecond}, r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
	r.logs.Write(pod, "dbt-job", printed)
	r.logs.Cut(pod, "dbt-job", len("one\ntwo\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\ntwo\n") }, wait, time.Millisecond)
	r.logs.Cut(pod, "dbt-job", len("on"))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len(printed) }, wait, time.Millisecond)
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.landsPrintedWhole(t)
}

// A rotated log that was read whole lands complete also when the container's
// end is seen long after its follow ended: the copy waits for the end.
func TestARotatedLogWhoseContainersEndIsSeenLateLandsWhole(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: 20 * time.Millisecond}, r.logs, r.bucket, r.spool, r.failed, slog.New(slog.DiscardHandler))
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first line\n") }, wait, time.Millisecond)
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", manyLines)
	r.logs.Close(pod, "dbt-job")
	require.Eventually(t, func() bool { return r.logs.Opens(pod, "dbt-job") >= 4 }, wait, time.Millisecond, "the log is opened again while no read showed the end")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.True(t, full.Complete)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, "first line\n"+manyLines, obj)
}

// A last read that goes further than the one before it starts LastReadWait
// anew: only reads that fail with nothing new in between are given up.
func TestALastReadThatGoesFurtherIsNotGivenUp(t *testing.T) {
	r := newRig(t)
	r.s = bucketlogs.New(bucketlogs.Config{EndWait: 200 * time.Millisecond, LastReadWait: 50 * time.Millisecond}, r.logs, r.bucket, r.spool,
		r.failed, slog.New(slog.DiscardHandler))
	r.logs.BreakReads(pod, "dbt-job", len("one\n"), 1)
	r.logs.Write(pod, "dbt-job", printed)
	r.logs.Cut(pod, "dbt-job", len("one\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\n") }, wait, time.Millisecond)
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	require.Eventually(t, func() bool { return r.logs.Opens(pod, "dbt-job") == 2 }, wait, time.Millisecond, "the first last read broke")
	r.logs.BreakReads(pod, "dbt-job", len("one\ntwo\n"), 1)
	r.landsPrintedWhole(t)
}

// Two reads that find a log rotated in different ways prove nothing: here the
// follow missed a line, and one of the last reads ends right before it, where
// the copy ends.
func TestLastReadsThatDisagreeAreNoProofOfAWholeCopy(t *testing.T) {
	r := newRig(t)
	r.logs.CutReads(pod, "dbt-job", len("on"), len(manyLines))
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.logs.Cut(pod, "dbt-job", len("first line\n"+manyLines))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("first line\n") }, wait, time.Millisecond)
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", manyLines+"missed\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))
	full := r.copied(t, "dbt-job")
	assert.Equal(t, uint64(len("first line\n"+manyLines)), full.Printed.Bytes)
	assert.False(t, full.Complete)
	assert.False(t, full.ReadToEnd)
}

// A last read that brought something new can have ended early too, so the log
// is read on until a read brings nothing new.
func TestALastReadThatEndsEarlyPastWhatWasReadIsReadOn(t *testing.T) {
	r := newRig(t)
	r.logs.CutReads(pod, "dbt-job", len("one\ntwo\n"))
	r.logs.Write(pod, "dbt-job", printed)
	r.logs.Cut(pod, "dbt-job", len("one\n"))
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) == len("one\n") }, wait, time.Millisecond)
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.landsPrintedWhole(t)
}
