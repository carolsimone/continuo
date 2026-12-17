package k8ssettings

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
