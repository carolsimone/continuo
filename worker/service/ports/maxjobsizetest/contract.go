package maxjobsizetest

import (
	"errors"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Source is a ports.MaxJobSize with the ways a test changes the ConfigMap it
// reads, as an admin would.
type Source interface {
	ports.MaxJobSize
	// Write makes the ConfigMap's key maxJobSize hold the maximum: memory and
	// CPU for every project, and mlMemory for the project ml, each as the chart
	// writes it, creating the ConfigMap when it is missing.
	Write(t testing.TB, cpu, memory, mlMemory string)
	// DropKey makes the ConfigMap hold no key maxJobSize.
	DropKey(t testing.TB)
	// WriteUnreadable makes the key hold a value that is no maximum.
	WriteUnreadable(t testing.TB)
	// ChangeAnotherKey changes a key of the ConfigMap that is not maxJobSize.
	ChangeAnotherKey(t testing.TB)
	// Delete removes the ConfigMap.
	Delete(t testing.TB)
}

// changeWait is how long a change of the ConfigMap may take to reach Current:
// within seconds, so a change applies with no restart.
const changeWait = 10 * time.Second

const gibibyte = int64(1) << 30

// RunContract holds the source newSource builds, whose ConfigMap is missing, to
// the behaviour every ports.MaxJobSize shares: a missing ConfigMap leaves the
// worker knowing no maximum; a written maximum, a raised one, a key left out (the
// chart's default), a value that is no maximum and a deletion are each read
// within seconds and signalled on Changed, and a change of another key of the
// ConfigMap is not.
func RunContract(t *testing.T, newSource func(t *testing.T) Source) {
	t.Run("a missing ConfigMap tells no maximum", func(t *testing.T) {
		unknown(t, newSource(t), "is missing")
	})

	t.Run("a maximum, a raise, a key left out, an unreadable value and a deletion arrive within seconds", func(t *testing.T) {
		s := newSource(t)
		drain(s)
		s.Write(t, "2", "2Gi", "16Gi")
		holds(t, s, pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 2000, MemoryBytes: 2 * gibibyte},
			Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: 16 * gibibyte}}})
		changed(t, s)

		s.Write(t, "2", "2Gi", "64Gi")
		holds(t, s, pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 2000, MemoryBytes: 2 * gibibyte},
			Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: 64 * gibibyte}}})
		changed(t, s)

		s.ChangeAnotherKey(t)
		select {
		case <-s.Changed():
			t.Fatal("a change of another key was signalled as a change of the maximum")
		case <-time.After(200 * time.Millisecond):
		}

		s.WriteUnreadable(t)
		unknown(t, s, "lots")
		changed(t, s)

		s.DropKey(t)
		holds(t, s, pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8 * gibibyte}})
		changed(t, s)

		s.Delete(t)
		unknown(t, s, "is missing")
		changed(t, s)
	})
}

// holds waits until the source reads the maximum want.
func holds(t *testing.T, s Source, want pkgmodel.MaxJobSizes) {
	t.Helper()
	require.Eventually(t, func() bool {
		got, err := s.Current()
		return err == nil && got.Equal(want)
	}, changeWait, 20*time.Millisecond, "the maximum %+v never arrived", want)
}

// unknown waits until the source knows no maximum, and checks that the problem
// says want.
func unknown(t *testing.T, s Source, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := s.Current()
		var e *ports.MaxJobSizeError
		return errors.As(err, &e)
	}, changeWait, 20*time.Millisecond, "the worker never read that it cannot tell the maximum Job size")
	_, err := s.Current()
	assert.ErrorContains(t, err, "the worker cannot tell the maximum Job size")
	assert.ErrorContains(t, err, want)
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
