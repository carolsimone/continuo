package otlpexport

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The test calls headersOf itself, because the folder of such a Secret cannot be made on
// every system: that of macOS holds one file for the two keys.
func TestASecretThatNamesAHeaderTwiceIsRefused(t *testing.T) {
	_, err := headersOf(map[string]string{"Authorization": "s3cret", "authorization": "s3cret too"})
	require.ErrorContains(t, err, "Authorization")
	assert.NotContains(t, err.Error(), "s3cret")
}
