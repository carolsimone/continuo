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

	copied := r.failedCopy(t, "dbt-job")
	assert.Equal(t, 5, strings.Count(copied, "@acme.de"), "the failed-log copy holds 5 rows of the row dump")
	assert.Contains(t, copied, "… 9,995 more rows like these were cut\n")
	assert.True(t, strings.HasSuffix(copied, validationresult.SentinelBegin+"\n"+`{"status":"error"}`+"\n"+validationresult.SentinelEnd+"\n"))
}

// A follow the bucket refused starts again from the first byte onto the
// worker's file folder, and its pass starts again with it: the record's facts
// and the failed-log copy hold each byte of the log once.
func TestAFollowThatStartsAgainStartsItsPassAgain(t *testing.T) {
	r := newRig(t)
	r.run(t)
	r.logs.Write(pod, "dbt-job", "first line\n")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return r.bucket.Writing(key) > 0 }, wait, time.Millisecond)
	r.bucket.Break(errors.New("SlowDown"))
	r.logs.Write(pod, "dbt-job", "last line\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.True(t, full.ReadToEnd)
	assert.Equal(t, uint64(len("first line\nlast line\n")), full.Printed.Bytes)
	assert.Equal(t, "first line\nlast line", full.Printed.LastLines)
	assert.Equal(t, "first line\nlast line\n", r.failedCopy(t, "dbt-job"))
}

// A failed-log copy the worker's file folder refuses leaves the record's
// facts: the pass still gives them, and the attempt goes without its
// failed-log copy.
func TestAFailedCopyTheDiskRefusesLeavesTheRecordsFacts(t *testing.T) {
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

// A bucket that refuses the log and a disk that refuses to keep it leave the
// record its facts: the pass still reads the log to its end, and writes its
// failed-log copy.
func TestABucketAndADiskThatRefuseTheLogLeaveTheRecordsFacts(t *testing.T) {
	r := newRig(t)
	r.bucket.Break(errors.New("AccessDenied"))
	r.spool.Break(errors.New("no space left on device"))
	r.logs.Write(pod, "dbt-job", "Running\nDatabase Error: boom\n")
	r.logs.Close(pod, "dbt-job")
	r.s.Seen(t.Context(), "a-1", "job-1", podWith(nil, ended("dbt-job", 1)))

	full := r.copied(t, "dbt-job")
	assert.False(t, full.Complete, "neither the bucket nor the disk holds the full log")
	assert.True(t, full.ReadToEnd)
	assert.Equal(t, "Running\nDatabase Error: boom", full.Printed.LastLines)
	assert.Equal(t, uint64(len("Running\nDatabase Error: boom\n")), full.Printed.Bytes)
	assert.Equal(t, "Running\nDatabase Error: boom\n", r.failedCopy(t, "dbt-job"))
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
	log := "continuo-file parse-cache in staged \"\"\nstage-in: the worker's file port refused the connection\n"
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
