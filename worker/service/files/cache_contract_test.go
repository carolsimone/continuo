package files_test

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/diskfiles"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The memory cache these tests use keeps copies as the worker's disk cache
// does: the same assertions hold for both. A copy reads whole from its start,
// and again after a seek; one opened before a newer copy replaced it keeps
// reading the bytes it opened; a dropped copy is gone; and a file larger than
// the limit is not kept.
func TestTheMemoryCacheKeepsCopiesAsTheDiskCacheDoes(t *testing.T) {
	const limit = 1 << 20
	disk, err := diskfiles.NewCache(t.TempDir(), limit)
	require.NoError(t, err)
	mem := newMemCache()
	mem.limit = limit
	for name, cache := range map[string]ports.FileCache{"memory": mem, "disk": disk} {
		t.Run(name, func(t *testing.T) {
			_, _, ok, err := cache.Open("parse-cache/sales/sha256-4be1")
			require.NoError(t, err)
			assert.False(t, ok, "nothing kept yet")

			require.NoError(t, cache.Keep("parse-cache/sales/sha256-4be1", "v1", 5, strings.NewReader("first")))
			first, version, ok, err := cache.Open("parse-cache/sales/sha256-4be1")
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, "v1", version)
			assertReads(t, first, "first")
			_, err = first.Seek(0, io.SeekStart)
			require.NoError(t, err)

			require.NoError(t, cache.Keep("parse-cache/sales/sha256-4be1", "v2", 6, strings.NewReader("second")))
			assertReads(t, first, "first")
			require.NoError(t, first.Close())
			second, version, ok, err := cache.Open("parse-cache/sales/sha256-4be1")
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, "v2", version)
			assertReads(t, second, "second")
			require.NoError(t, second.Close())

			require.NoError(t, cache.Drop("parse-cache/sales/sha256-4be1"))
			_, _, ok, err = cache.Open("parse-cache/sales/sha256-4be1")
			require.NoError(t, err)
			assert.False(t, ok, "a dropped copy is gone")

			big := bytes.Repeat([]byte("p"), limit+1)
			require.ErrorIs(t, cache.Keep("big", "v1", int64(len(big)), bytes.NewReader(big)), ports.ErrTooLargeToKeep)
		})
	}
}

// assertReads reads body to its end and compares what it read with want.
func assertReads(t *testing.T, body io.Reader, want string) {
	t.Helper()
	got, err := io.ReadAll(body)
	require.NoError(t, err)
	assert.Equal(t, want, string(got))
}
