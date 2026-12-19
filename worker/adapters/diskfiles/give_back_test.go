package diskfiles_test

import (
	"bytes"
	"os"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/diskfiles"
	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
	"github.com/stretchr/testify/require"
)

// The cache gives back its copies as every ports.KeptCopies does, the copy
// used longest ago first, its files leaving the folder.
func TestTheCacheKeepsTheKeptCopiesContract(t *testing.T) {
	filefoldertest.RunKeptCopiesContract(t, func(t *testing.T) filefoldertest.Copies {
		c, err := diskfiles.NewCache(t.TempDir(), 1<<30)
		require.NoError(t, err)
		return filefoldertest.Copies{KeptCopies: c,
			Keep: func(t *testing.T, key string, size int64) {
				require.NoError(t, c.Keep(key, "v1", size, bytes.NewReader(make([]byte, size))))
			},
			Kept: func(t *testing.T, key string) bool {
				body, _, ok, err := c.Open(key)
				require.NoError(t, err)
				if ok {
					require.NoError(t, body.Close())
				}
				return ok
			}}
	})
}

// A copy the cache gives back leaves the folder, so the file folder's
// measure no longer counts it.
func TestACopyGivenBackLeavesTheFolder(t *testing.T) {
	dir := t.TempDir()
	c, err := diskfiles.NewCache(dir, 1<<30)
	require.NoError(t, err)
	require.NoError(t, c.Keep("parse-cache", "v1", 4096, bytes.NewReader(make([]byte, 4096))))
	require.Equal(t, int64(4096), c.GiveBack(1))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}
