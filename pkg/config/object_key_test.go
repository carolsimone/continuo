package config_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

// The install key is read as a credential, from OBJECT_ENCRYPTION_KEY or the
// file OBJECT_ENCRYPTION_KEY_FILE names, as standard base64 of 32 bytes.
func TestLoadObjectEncryptionKey_ReadsThirtyTwoBytes(t *testing.T) {
	const encoded = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="
	t.Setenv("OBJECT_ENCRYPTION_KEY", encoded)
	t.Setenv("OBJECT_ENCRYPTION_KEY_FILE", "")
	v := &pkgconfig.Validator{}
	assert.Equal(t, bytes.Repeat([]byte{1}, 32), pkgconfig.LoadObjectEncryptionKey(v))
	assert.Empty(t, v.Missing())

	file := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(file, []byte(encoded+"\n"), 0o600))
	t.Setenv("OBJECT_ENCRYPTION_KEY", "")
	t.Setenv("OBJECT_ENCRYPTION_KEY_FILE", file)
	v = &pkgconfig.Validator{}
	assert.Equal(t, bytes.Repeat([]byte{1}, 32), pkgconfig.LoadObjectEncryptionKey(v), "the key is read from its file too")
	assert.Empty(t, v.Missing())
}

// Without the key, or with a value that is no key of 32 bytes, the component
// fails its start-up validation, and the problem never quotes the value.
func TestLoadObjectEncryptionKey_RefusesAMissingOrWrongKey(t *testing.T) {
	for name, value := range map[string]string{
		"unset":     "",
		"no base64": "not base64!",
		"16 bytes":  "AQEBAQEBAQEBAQEBAQEBAQ==",
		"33 bytes":  "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEB",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("OBJECT_ENCRYPTION_KEY", value)
			t.Setenv("OBJECT_ENCRYPTION_KEY_FILE", "")
			v := &pkgconfig.Validator{}
			assert.Nil(t, pkgconfig.LoadObjectEncryptionKey(v))
			problems := strings.Join(v.Missing(), ",")
			assert.Contains(t, problems, "OBJECT_ENCRYPTION_KEY")
			if value != "" {
				assert.NotContains(t, problems, value, "the problem never quotes the key")
			}
		})
	}
}
