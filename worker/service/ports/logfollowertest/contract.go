package logfollowertest

import (
	"context"
	"io"
	"math"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Logs are container logs a test writes, and the ports.LogFollower that
// reads them.
type Logs interface {
	ports.LogFollower
	// Write appends s to what the pod's container printed.
	Write(pod, container, s string)
	// Close ends the pod's container.
	Close(pod, container string)
	// CutFollows makes the next n follows of the pod's container end where
	// the log ends at that moment, as the kubelet ends one when its machine
	// has no inotify instance left. One of a log that holds nothing does not
	// open.
	CutFollows(pod, container string, n int)
	// BreakFollow makes the next follow of the pod's container that is not cut
	// break once it has read at bytes, as a connection that drops does.
	BreakFollow(pod, container string, at int)
	// BreakReads makes the next n reads of the pod's container without a
	// follow break, each once it has read at bytes.
	BreakReads(pod, container string, at, n int)
	// CutReads makes the next reads of the pod's container without a follow
	// end as if the log did, one for each at, once it has read that many
	// bytes.
	CutReads(pod, container string, at ...int)
}

// RunContract runs what the worker's services rely on in a ports.LogFollower
// against the logs open returns, which hold none yet.
func RunContract(t *testing.T, open func(t *testing.T) Logs) {
	const pod, container = "job-1-a", "dbt-job"

	t.Run("a cut follow hands over the whole lines printed, then ErrFollowCut", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntwo\n")
		logs.CutFollows(pod, container, 1)
		got, err := follow(t, logs, pod, container)
		assert.Equal(t, "one\ntwo\n", got)
		require.ErrorIs(t, err, ports.ErrFollowCut)
	})

	t.Run("a cut follow hands over no part of a line the container has not ended", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntw")
		logs.CutFollows(pod, container, 1)
		got, err := follow(t, logs, pod, container)
		assert.Equal(t, "one\n", got)
		require.ErrorIs(t, err, ports.ErrFollowCut)
	})

	t.Run("a follow cut before the container printed does not open", func(t *testing.T) {
		logs := open(t)
		logs.CutFollows(pod, container, 1)
		_, err := logs.FollowLog(Within(t), pod, container)
		require.Error(t, err)
		require.NotErrorIs(t, err, ports.ErrLogGone)
	})

	t.Run("a follow that breaks ends as neither a whole log nor a cut one", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntwo\n")
		logs.BreakFollow(pod, container, len("one\n"))
		got, err := follow(t, logs, pod, container)
		assert.Equal(t, "one\n", got)
		require.Error(t, err)
		require.NotErrorIs(t, err, ports.ErrFollowCut)
	})

	t.Run("the follow after a cut one reads the whole log to its end", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\n")
		logs.CutFollows(pod, container, 1)
		_, err := follow(t, logs, pod, container)
		require.ErrorIs(t, err, ports.ErrFollowCut)
		logs.Write(pod, container, "two\n")
		logs.Close(pod, container)
		got, err := follow(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\ntwo\n", got)
	})

	t.Run("a follow hands over the end of a log that ends in no line break", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntwo")
		logs.Close(pod, container)
		got, err := follow(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\ntwo", got)
	})

	t.Run("a read without following ends where the log ends, while every follow is cut", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntwo")
		logs.CutFollows(pod, container, math.MaxInt)
		_, err := follow(t, logs, pod, container)
		require.ErrorIs(t, err, ports.ErrFollowCut)
		got, err := read(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\ntwo", got, "the container still runs")
		logs.Write(pod, container, "\nthree")
		logs.Close(pod, container)
		got, err = read(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\ntwo\nthree", got)
	})

	t.Run("a read without following that breaks is no whole log, and the next one is", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntwo\n")
		logs.Close(pod, container)
		logs.BreakReads(pod, container, len("one\n"), 1)
		got, err := read(t, logs, pod, container)
		assert.Equal(t, "one\n", got)
		require.Error(t, err)
		require.NotErrorIs(t, err, ports.ErrLogGone)
		got, err = read(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\ntwo\n", got)
	})

	t.Run("a read that ends before the log looks like one that read it whole", func(t *testing.T) {
		logs := open(t)
		logs.Write(pod, container, "one\ntwo\n")
		logs.Close(pod, container)
		logs.CutReads(pod, container, len("one\n"), len("on"))
		got, err := read(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\n", got)
		got, err = read(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "on", got)
		got, err = read(t, logs, pod, container)
		require.NoError(t, err)
		assert.Equal(t, "one\ntwo\n", got)
	})
}

// follow reads one follow of the container's log to its end, and returns why
// it ended, nil for io.EOF.
func follow(t *testing.T, logs ports.LogFollower, pod, container string) (string, error) {
	t.Helper()
	return readTo(logs.FollowLog(Within(t), pod, container))
}

// read is follow for a read without following.
func read(t *testing.T, logs ports.LogFollower, pod, container string) (string, error) {
	t.Helper()
	return readTo(logs.ReadPodLog(Within(t), pod, container))
}

func readTo(log io.ReadCloser, err error) (string, error) {
	if err != nil {
		return "", err
	}
	defer func() { _ = log.Close() }()
	data, err := io.ReadAll(log)
	return string(data), err
}

// Within is a context that ends after 10 seconds, so a read that waits for
// bytes that never come fails the test instead of hanging it.
func Within(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}
