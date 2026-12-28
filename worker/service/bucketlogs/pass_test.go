package bucketlogs_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loudLog is about 10 MB of lines of about 1 KB with a run of 10,000 table
// rows inside, then an error and a result block, as a loud failing model
// prints them.
func loudLog() string {
	var log strings.Builder
	for i := 0; log.Len() < 10<<20; i++ {
		fmt.Fprintf(&log, "%05d %s\n", i, strings.Repeat("shout ", 170))
		if i == 5000 {
			for j := range 10000 {
				fmt.Fprintf(&log, "| %d | customer%d@acme.de | DE |\n", 100000+j, j)
			}
		}
	}
	log.WriteString("Runtime Error in model loud_model: the shout stopped\n")
	log.WriteString(validationresult.SentinelBegin + "\n" + `{"status":"error"}` + "\n" + validationresult.SentinelEnd + "\n")
	return log.String()
}

// failedCopy reads the failed-log copy of the attempt a-1's container.
func (r rig) failedCopy(t *testing.T, container string) string {
	t.Helper()
	body, err := r.s.OpenFailedCopy("a-1", container)
	require.NoError(t, err)
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	return string(data)
}

// A loud log goes through one follow, which the follower hands over in small
// pieces: the bucket holds the full log whole, the pass gives the record its
// result block, last lines and byte total, and the failed-log copy on the
// worker's file folder has its row dump cut and its result block whole.
func TestALoudLogGoesThroughOneFollow(t *testing.T) {
	r := newRig(t)
	log := loudLog()
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	for rest := log; len(rest) > 0; {
		n := min(4<<10, len(rest))
		r.logs.Write(pod, "dbt-job", rest[:n])
		rest = rest[n:]
	}
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	// The pass over 10 MB takes seconds under the race detector.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	full := r.s.Copied(ctx, "a-1", "dbt-job")
	assert.True(t, full.Complete)
	assert.True(t, full.ReadToEnd)
	obj, _ := r.bucket.Object(key)
	assert.Equal(t, len(log), len(obj), "the bucket holds the full log")
	assert.True(t, obj == log, "the bucket holds the full log as it was printed")
	assert.Equal(t, uint64(len(log)), full.Printed.Bytes)
	assert.Equal(t, `{"status":"error"}`, full.Printed.ResultBlock)
	assert.True(t, strings.HasSuffix(full.Printed.LastLines, "\nRuntime Error in model loud_model: the shout stopped"))
	assert.False(t, r.spool.Holds(key), "the log backup leaves the file folder once the bucket landed the log")

	copied := r.failedCopy(t, "dbt-job")
	assert.Equal(t, 5, strings.Count(copied, "@acme.de"), "the failed-log copy holds 5 rows of the row dump")
	assert.Contains(t, copied, "… 9,995 more rows like these were cut\n")
	assert.True(t, strings.HasSuffix(copied, validationresult.SentinelBegin+"\n"+`{"status":"error"}`+"\n"+validationresult.SentinelEnd+"\n"))
}

// A follow the bucket refused goes on, and so does its pass: the log rotates
// after the refusal, so a read opened again would get only the newest file,
// and the record's facts and the failed-log copy hold each byte of the log
// once, those before the rotation too.
func TestARefusalKeepsTheFollowAndItsPass(t *testing.T) {
	r := newRig(t)
	r.run(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", manyLines+"last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.True(t, full.ReadToEnd)
	assert.Equal(t, uint64(len("first line\n"+manyLines+"last line\n")), full.Printed.Bytes)
	assert.True(t, strings.HasSuffix(full.Printed.LastLines, "one more line\nlast line"))
	assert.Equal(t, "first line\n"+manyLines+"last line\n", r.failedCopy(t, "dbt-job"))
}

// A log backup the worker's file folder refuses leaves the upload going on,
// whether the folder refuses it from its first byte or midway: the bucket
// lands the whole log, complete, the folder holds nothing of it, and the
// worker logs that the log goes on without a log backup.
func TestALogBackupTheFolderRefusesLeavesTheUpload(t *testing.T) {
	for name, midway := range map[string]bool{"from its first byte": false, "midway": true} {
		t.Run(name, func(t *testing.T) {
			spool := spooltest.NewFake()
			if !midway {
				spool.Break(errors.New("no space left on device"))
			}
			r := newRigWith(t, spool, spooltest.NewFake())
			r.logs.Write(pod, "dbt-job", "first line\n")
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
			require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
			if midway {
				spool.Break(errors.New("no space left on device"))
			}
			r.logs.Write(pod, "dbt-job", "last line\n")
			r.logs.Close(pod, "dbt-job")
			r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 0)))

			full := r.copied(t, "dbt-job")
			assert.True(t, full.Complete)
			obj, _ := r.bucket.Object(key)
			assert.Equal(t, "first line\nlast line\n", obj)
			assert.False(t, spool.Holds(key))
			logged := r.logged.String()
			assert.Contains(t, logged, "refused a log's log backup; the log goes on to the customer's bucket without one")
			assert.NotContains(t, logged, "level=ERROR")
		})
	}
}

// A bucket that refuses a write midway and a file folder that refuses the log
// backup lose the log: the record says the bucket does not hold it whole, the
// worker logs why, naming the log's address, and the facts and the
// failed-log copy are the one pass's, which read the log once, to its end,
// through a rotation after the refusal.
func TestABucketAndAFolderThatRefuseTheLogLeaveTheRecordsFacts(t *testing.T) {
	spool := spooltest.NewFake()
	spool.Break(errors.New("no space left on device"))
	r := newRigWith(t, spool, spooltest.NewFake())
	r.logs.Write(pod, "dbt-job", "Running\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.bucket.Break(errors.New("AccessDenied"))
	r.logs.Rotate(pod, "dbt-job")
	r.logs.Write(pod, "dbt-job", manyLines+"Database Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete, "neither the bucket nor the file folder holds the full log")
	assert.True(t, full.ReadToEnd)
	assert.True(t, strings.HasSuffix(full.Printed.LastLines, "one more line\nDatabase Error: boom"))
	assert.Equal(t, uint64(len("Running\n"+manyLines+"Database Error: boom\n")), full.Printed.Bytes)
	assert.Equal(t, "Running\n"+manyLines+"Database Error: boom\n", r.failedCopy(t, "dbt-job"))
	_, inBucket := r.bucket.Object(key)
	assert.False(t, inBucket)
	assert.False(t, spool.Holds(key))
	logged := r.logged.String()
	assert.Contains(t, logged, "level=ERROR")
	assert.Contains(t, logged, "both refused a log; it is lost")
	assert.Contains(t, logged, "location=s3://acme-logs/continuo/"+key)
	assert.Contains(t, logged, "AccessDenied")
	assert.Contains(t, logged, "no space left on device")
}

// A log the bucket refuses to land, whose log backup the file folder refuses
// to complete, is lost: the record says the bucket does not hold it whole,
// and the worker logs why, naming the log's address.
func TestALogBackupTheFolderRefusesToCompleteLosesALogTheBucketRefused(t *testing.T) {
	r := newRig(t)
	r.bucket.Stall()
	r.logs.Write(pod, "dbt-job", "Database Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	require.True(t, r.passed(t, "dbt-job").ReadToEnd, "the follow read the log whole")
	r.spool.Break(errors.New("no space left on device"))
	r.bucket.Break(errors.New("InternalError"))
	r.bucket.Unstall()

	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete)
	assert.Equal(t, "Database Error: boom", full.Printed.LastLines)
	assert.False(t, r.spool.Holds(key))
	logged := r.logged.String()
	assert.Contains(t, logged, "both refused a log; it is lost")
	assert.Contains(t, logged, "location=s3://acme-logs/continuo/"+key)
}

// A failed-log copy the worker's file folder refuses leaves the record's
// facts: the pass still gives them, and the attempt goes without its
// failed-log copy.
func TestAFailedCopyTheFolderRefusesLeavesTheRecordsFacts(t *testing.T) {
	failed := spooltest.NewFake()
	failed.Break(errors.New("no space left on device"))
	r := newRigOn(t, failed)
	r.logs.Write(pod, "dbt-job", "Database Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.True(t, full.Complete)
	assert.Equal(t, "Database Error: boom", full.Printed.LastLines)
	_, err := r.s.OpenFailedCopy("a-1", "dbt-job")
	assert.ErrorIs(t, err, ports.ErrLogNotFound)
}

// The failed-log copies a worker that stopped left are deleted when it
// starts, and an attempt's once the attempt is released.
func TestFailedCopiesAreDeletedAtStartAndOnceReleased(t *testing.T) {
	failed := spooltest.NewFake()
	left, err := failed.Create("job-0/a-0/dbt-job.log")
	require.NoError(t, err)
	_, err = left.Write([]byte("left by the worker that stopped"))
	require.NoError(t, err)
	require.NoError(t, left.Complete())

	r := newRigOn(t, failed)
	assert.False(t, failed.Holds("job-0/a-0/dbt-job.log"), "a copy a stopped worker left is deleted at start")

	r.logs.Write(pod, "dbt-job", "Database Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	r.copied(t, "dbt-job")
	require.True(t, failed.Holds(key))
	r.s.Release("a-1")
	require.Eventually(t, func() bool { return !failed.Holds(key) }, wait, time.Millisecond)
	_, err = r.s.OpenFailedCopy("a-1", "dbt-job")
	assert.ErrorIs(t, err, ports.ErrLogNotFound)
}

// A bucket and a file folder that refuse the log from its first byte leave
// the record its facts too: the pass reads the log once, to its end, and
// writes its failed-log copy, and the worker logs that the log is lost.
func TestABucketAndAFolderThatRefuseTheLogFromItsStartLeaveTheRecordsFacts(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("AccessDenied"))
	r.spool.Break(errors.New("no space left on device"))
	r.logs.Write(pod, "dbt-job", "Running\nDatabase Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete, "neither the bucket nor the file folder holds the full log")
	assert.True(t, full.ReadToEnd)
	assert.Equal(t, "Running\nDatabase Error: boom", full.Printed.LastLines)
	assert.Equal(t, uint64(len("Running\nDatabase Error: boom\n")), full.Printed.Bytes)
	assert.Equal(t, "Running\nDatabase Error: boom\n", r.failedCopy(t, "dbt-job"))
	assert.NotContains(t, r.logged.String(), "without one", "the log is lost, not on its way to the bucket")
	assert.Contains(t, r.logged.String(), "both refused a log; it is lost")
}

// A pass that ended gives its facts whenever they are asked for, also once
// the wait for them has run out, as the end of an attempt asks for an init
// container's block after a slow bucket took its whole wait.
func TestTheFactsOfAPassThatEndedGoWithAWaitThatRanOut(t *testing.T) {
	r := newRig(t)
	r.logs.Write(pod, "dbt-job", "Database Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))
	require.Equal(t, "Database Error: boom", r.copied(t, "dbt-job").Printed.LastLines)

	over, cancel := context.WithCancel(t.Context())
	cancel()
	for range 50 {
		full := r.s.Copied(over, "a-1", "dbt-job")
		require.Equal(t, "Database Error: boom", full.Printed.LastLines)
		require.True(t, full.Complete, "the copy is done too")
	}
}

// A pass over a log the worker does not follow, a stage step's, gives its
// facts and writes its failed-log copy like any other pass, and the copy goes
// once the attempt is released; a second pass over the same container gives
// the first one's facts.
func TestAPassOverAStageStepsLogKeepsItsFailedCopy(t *testing.T) {
	r := newRig(t)
	log := "continuo-file parse-cache in staged \"\"\nstage-in: no connection to the worker's file port opened in 15s\n"
	full := r.s.PassOver(t.Context(), "a-1", "job-1", recipe.StageInContainer, strings.NewReader(log))
	assert.True(t, full.ReadToEnd)
	assert.Empty(t, full.Location, "the bucket holds no full log of a stage step")
	assert.Equal(t, uint64(len(log)), full.Printed.Bytes)
	assert.Equal(t, strings.TrimSuffix(log, "\n"), full.Printed.LastLines)
	assert.Equal(t, log, r.failedCopy(t, recipe.StageInContainer))

	again := r.s.PassOver(t.Context(), "a-1", "job-1", recipe.StageInContainer, strings.NewReader("other"))
	assert.Equal(t, full.Printed, again.Printed)

	r.s.Release("a-1")
	require.Eventually(t, func() bool { return !r.failed.Holds("job-1/a-1/" + recipe.StageInContainer + ".log") }, wait, time.Millisecond)
}
