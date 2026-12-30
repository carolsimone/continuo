package k8ssettings

import (
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// The switch reads as Kubernetes users write a boolean, with the spaces a
// value written from a file may carry, and names a value that is no boolean.
func TestTheSwitchReadsABooleanAndNamesAnythingElse(t *testing.T) {
	for value, paused := range map[string]bool{"true": true, "True": true, " true\n": true, "1": true, "t": true,
		"false": false, "FALSE": false, "0": false} {
		got, err := pausedOf(map[string]string{PausedKey: value}, nil)
		require.NoError(t, err, "%q", value)
		assert.Equal(t, paused, got, "%q", value)
	}
	got, err := pausedOf(map[string]string{}, nil)
	require.NoError(t, err)
	assert.False(t, got, "a ConfigMap with no key paused is not paused")
	_, err = pausedOf(map[string]string{PausedKey: "yes"}, nil)
	assert.EqualError(t, err, `its value "yes" is no boolean (true or false)`)
}

// A ConfigMap may hold the key paused under binaryData, as a manifest or a
// call to the API may write it: the switch reads it there too, so a pause
// written that way pauses the worker, and a value that is no boolean there,
// such as one kubectl wrote from a file that is not UTF-8, leaves the worker
// unable to tell.
func TestTheSwitchReadsTheKeyUnderBinaryDataToo(t *testing.T) {
	got, err := pausedOf(nil, map[string][]byte{PausedKey: []byte("true\n")})
	require.NoError(t, err)
	assert.True(t, got, "a pause under binaryData pauses the worker")
	_, err = pausedOf(nil, map[string][]byte{PausedKey: {0xff, 0x00}})
	assert.EqualError(t, err, `its value "\xff\x00" is no boolean (true or false)`)
}

// A long value that is no boolean is quoted only in part, so the problem
// text stays short whatever the ConfigMap holds (up to 1 MiB).
func TestALongValueIsQuotedInPart(t *testing.T) {
	_, err := pausedOf(map[string]string{PausedKey: strings.Repeat("y", 1<<20)}, nil)
	require.Error(t, err)
	assert.Less(t, len(err.Error()), 200)
	assert.Contains(t, err.Error(), "is no boolean")
}

// The maximum Job size is read under binaryData too, and what is wrong with a
// long value is kept only in part.
func TestTheMaximumIsReadUnderBinaryDataAndALongProblemIsKeptInPart(t *testing.T) {
	got, err := maxJobSizesOf(&corev1.ConfigMap{BinaryData: map[string][]byte{MaxJobSizeKey: []byte(`{"default":{"cpu":"2","memory":"2Gi"}}`)}}, "worker-settings")
	require.NoError(t, err)
	assert.Equal(t, pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 2000, MemoryBytes: 2 << 30}}, got)

	_, err = maxJobSizesOf(&corev1.ConfigMap{Data: map[string]string{MaxJobSizeKey: `{"` + strings.Repeat("y", 1<<20) + `":1}`}}, "worker-settings")
	require.Error(t, err)
	assert.Less(t, len(err.Error()), 700)
}

// The part kept of a long problem ends at a whole character, whatever its
// characters are: the worker sends it to execution-controller, and a message
// that is not UTF-8 cannot be sent.
func TestALongProblemIsCutAtAWholeCharacter(t *testing.T) {
	for _, before := range []string{"", "y", "yy", "yyy"} {
		_, err := maxJobSizesOf(&corev1.ConfigMap{Data: map[string]string{MaxJobSizeKey: `{"` + before + strings.Repeat("日", 1000) + `":1}`}}, "worker-settings")
		require.Error(t, err)
		assert.True(t, utf8.ValidString(err.Error()), "%q before the long name", before)
		assert.Less(t, len(err.Error()), 700)
	}
}

// Every setting Current returns is of one version of the ConfigMap, also while
// a change arrives: the attempt owner would otherwise judge a Run by the pause
// of one version and the maximum Job size of another, and accept a Job that
// neither allows.
func TestCurrentReturnsTheSettingsOfOneVersion(t *testing.T) {
	version := func(paused, memory string) *corev1.ConfigMap {
		return &corev1.ConfigMap{Data: map[string]string{PausedKey: paused, MaxJobSizeKey: `{"default":{"cpu":"4","memory":"` + memory + `"}}`}}
	}
	running, paused := version("false", "1Gi"), version("true", "64Gi")
	w := New(nil, "continuo", "worker-settings", slog.New(slog.DiscardHandler))
	w.read(running)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 20_000 {
			w.read(paused)
			w.read(running)
		}
	}()
	deadline := time.After(30 * time.Second)
	for {
		got := w.Current()
		require.NoError(t, got.MaxJobSizeProblem)
		require.Equal(t, got.PauseProblem != nil, got.MaxJobSizes.Default.MemoryBytes == 64<<30, "the pause and the maximum are of two versions: %+v", got)
		select {
		case <-done:
			return
		case <-deadline:
			t.Fatal("the changes of the ConfigMap never ended")
		default:
		}
	}
}
