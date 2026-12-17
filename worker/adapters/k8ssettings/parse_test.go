package k8ssettings

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The switch reads as Kubernetes users write a boolean, with the spaces a
// value written from a file may carry, and names a value that is no boolean.
func TestTheSwitchReadsABooleanAndNamesAnythingElse(t *testing.T) {
	for value, paused := range map[string]bool{"true": true, "True": true, " true\n": true, "1": true, "t": true,
		"false": false, "FALSE": false, "0": false} {
		got, err := pausedOf(map[string]string{PausedKey: value})
		require.NoError(t, err, "%q", value)
		assert.Equal(t, paused, got, "%q", value)
	}
	got, err := pausedOf(map[string]string{})
	require.NoError(t, err)
	assert.False(t, got, "a ConfigMap with no key paused is not paused")
	_, err = pausedOf(map[string]string{PausedKey: "yes"})
	assert.EqualError(t, err, `its value "yes" is no boolean (true or false)`)
}
