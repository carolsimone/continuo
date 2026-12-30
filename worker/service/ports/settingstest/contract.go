package settingstest

import (
	"errors"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/require"
)

// Keys are what a test writes into the settings ConfigMap, each as the chart
// writes it; an empty one is a key left out.
type Keys struct {
	Paused     string
	MaxJobSize string
}

// Source is a ports.Settings with the ways a test changes the ConfigMap it
// reads, as an admin would.
type Source interface {
	ports.Settings
	// Write makes the ConfigMap hold the keys, all in one change, creating it
	// when it is missing.
	Write(t testing.TB, k Keys)
	// Delete removes the ConfigMap.
	Delete(t testing.TB)
}

// changeWait is how long a change of the ConfigMap may take to reach Current:
// within seconds, so a change applies with no restart.
const changeWait = 10 * time.Second

const gibibyte = int64(1) << 30

// What the contract writes under the key maxJobSize: the maximum maxOf(16),
// the maximum maxOf(64), and a value that is no maximum.
const (
	max16       = `{"default":{"cpu":"2","memory":"2Gi"},"projects":{"ml":{"memory":"16Gi"}}}`
	max64       = `{"default":{"cpu":"2","memory":"2Gi"},"projects":{"ml":{"memory":"64Gi"}}}`
	notAMaximum = `{"default":{"cpu":"4","memory":"lots"},"projects":{}}`
)

// maxOf is a maximum of 2 cores and 2 GiB, and of ml GiB for the project ml.
func maxOf(ml int64) pkgmodel.MaxJobSizes {
	return pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 2000, MemoryBytes: 2 * gibibyte},
		Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: ml * gibibyte}}}
}

// RunContract holds the source newSource builds, whose ConfigMap is missing, to
// the behaviour every ports.Settings shares: a missing ConfigMap leaves the
// worker unable to tell either setting; each change of a setting, a key left
// out (not paused, and the chart's default maximum), a value that cannot be
// read, which leaves the other setting as it is, and a deletion are read within
// seconds and signalled on Changed.
func RunContract(t *testing.T, newSource func(t *testing.T) Source) {
	t.Run("a missing ConfigMap tells neither setting", func(t *testing.T) {
		s := newSource(t)
		becomes(t, s, missing)
	})

	t.Run("each change of the pause arrives within seconds", func(t *testing.T) {
		s := newSource(t)
		drain(s)
		for _, step := range []struct {
			paused string
			want   func(error) bool
		}{
			{"true", pausedByTheCustomer},
			{"false", none},
			{"maybe", pauseUnknown("no boolean")},
			{"", none},
		} {
			s.Write(t, Keys{Paused: step.paused, MaxJobSize: max16})
			becomes(t, s, func(got ports.CurrentSettings) bool {
				return step.want(got.PauseProblem) && got.MaxJobSizeProblem == nil && got.MaxJobSizes.Equal(maxOf(16))
			})
			changed(t, s)
		}
		s.Delete(t)
		becomes(t, s, missing)
		changed(t, s)
	})

	t.Run("each change of the maximum Job size arrives within seconds", func(t *testing.T) {
		s := newSource(t)
		drain(s)
		for _, step := range []struct {
			most string
			want pkgmodel.MaxJobSizes
		}{
			{max16, maxOf(16)},
			{max64, maxOf(64)},
			{notAMaximum, pkgmodel.MaxJobSizes{}},
			{"", pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8 * gibibyte}}},
		} {
			s.Write(t, Keys{Paused: "false", MaxJobSize: step.most})
			becomes(t, s, func(got ports.CurrentSettings) bool {
				problem := none
				if step.most == notAMaximum {
					problem = maxUnknown("lots")
				}
				return got.PauseProblem == nil && problem(got.MaxJobSizeProblem) && got.MaxJobSizes.Equal(step.want)
			})
			changed(t, s)
		}
	})
}

// missing tells whether got is of a missing ConfigMap.
func missing(got ports.CurrentSettings) bool {
	return pauseUnknown("is missing")(got.PauseProblem) && maxUnknown("is missing")(got.MaxJobSizeProblem) && got.MaxJobSizes.Equal(pkgmodel.MaxJobSizes{})
}

// none is whether there is no problem.
func none(err error) bool { return err == nil }

// pausedByTheCustomer is whether the problem is a pause the customer asked for.
func pausedByTheCustomer(err error) bool {
	var e *ports.PauseError
	return errors.As(err, &e) && e.Err == nil && strings.Contains(e.Error(), "paused by the customer (")
}

// pauseUnknown is whether the problem is that the worker cannot tell whether it
// is paused, for a reason that says why.
func pauseUnknown(why string) func(error) bool {
	return func(err error) bool {
		var e *ports.PauseError
		return errors.As(err, &e) && e.Err != nil && strings.Contains(e.Err.Error(), why) &&
			strings.Contains(e.Error(), "the worker cannot tell whether its customer paused it")
	}
}

// maxUnknown is whether the problem is that the worker cannot tell the maximum
// Job size, for a reason that says why.
func maxUnknown(why string) func(error) bool {
	return func(err error) bool {
		var e *ports.MaxJobSizeError
		return errors.As(err, &e) && e.Err != nil && strings.Contains(e.Err.Error(), why) &&
			strings.Contains(e.Error(), "the worker cannot tell the maximum Job size")
	}
}

// becomes waits until the source reads settings that want accepts.
func becomes(t *testing.T, s Source, want func(ports.CurrentSettings) bool) {
	t.Helper()
	require.Eventually(t, func() bool { return want(s.Current()) }, changeWait, 10*time.Millisecond, "the change never arrived")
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
