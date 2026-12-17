package pausetest

import (
	"errors"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Source is a ports.Pause with the ways a test changes the ConfigMap it
// reads, as the customer would.
type Source interface {
	ports.Pause
	// Pause makes the ConfigMap's key paused true, creating the ConfigMap
	// when it is missing.
	Pause(t testing.TB)
	// Unpause makes the key paused false.
	Unpause(t testing.TB)
	// DropKey makes the ConfigMap hold no key paused.
	DropKey(t testing.TB)
	// WriteUnreadable makes the key paused hold a value that is no boolean.
	WriteUnreadable(t testing.TB)
	// Delete removes the ConfigMap.
	Delete(t testing.TB)
}

// changeWait is how long a change of the ConfigMap may take to reach Paused:
// within seconds, so a change applies with no restart.
const changeWait = 10 * time.Second

// RunContract holds the source newSource builds, whose ConfigMap is missing,
// to the behaviour every ports.Pause shares: a missing ConfigMap leaves the
// worker unable to tell whether it is paused; a pause, an unpause, a key left
// out (not paused), a value that is no boolean and a deletion are each read
// within seconds and signalled on Changed.
func RunContract(t *testing.T, newSource func(t *testing.T) Source) {
	t.Run("a missing ConfigMap cannot tell whether the worker is paused", func(t *testing.T) {
		s := newSource(t)
		cannotTell(t, s, "is missing")
	})

	t.Run("a pause, an unpause, a key left out, an unreadable value and a deletion arrive within seconds", func(t *testing.T) {
		s := newSource(t)
		drain(s)
		s.Pause(t)
		require.Eventually(t, func() bool {
			var e *ports.PauseError
			return errors.As(s.Paused(), &e) && e.Err == nil
		}, changeWait, 20*time.Millisecond, "the pause never arrived")
		assert.Contains(t, s.Paused().Error(), "paused by the customer (")
		changed(t, s)

		s.Unpause(t)
		notPaused(t, s, "the unpause never arrived")
		changed(t, s)

		s.WriteUnreadable(t)
		cannotTell(t, s, "no boolean")
		changed(t, s)

		s.DropKey(t)
		notPaused(t, s, "a ConfigMap with no key paused is not read as not paused")
		changed(t, s)

		s.Delete(t)
		cannotTell(t, s, "is missing")
		changed(t, s)
	})
}

// notPaused waits until the source reads the worker as not paused.
func notPaused(t *testing.T, s Source, msg string) {
	t.Helper()
	require.Eventually(t, func() bool { return s.Paused() == nil }, changeWait, 20*time.Millisecond, msg)
}

// cannotTell waits until the source cannot tell whether the worker is
// paused, and checks that the problem says want.
func cannotTell(t *testing.T, s Source, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var e *ports.PauseError
		return errors.As(s.Paused(), &e) && e.Err != nil
	}, changeWait, 20*time.Millisecond, "the worker never read that it cannot tell whether it is paused")
	assert.Contains(t, s.Paused().Error(), "the worker cannot tell whether its customer paused it")
	assert.Contains(t, s.Paused().Error(), want)
}

// changed checks that Changed holds a value, and takes it.
func changed(t *testing.T, s Source) {
	t.Helper()
	select {
	case <-s.Changed():
	case <-time.After(changeWait):
		t.Fatal("Changed received nothing after the change")
	}
	drain(s)
}

// drain takes a value Changed holds, if any.
func drain(s Source) {
	select {
	case <-s.Changed():
	default:
	}
}
