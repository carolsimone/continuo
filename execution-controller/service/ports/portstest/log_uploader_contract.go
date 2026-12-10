// Package portstest holds contract suites for execution-controller's technical
// ports, so an in-memory fake and the adapter behind a port are held to the
// same behaviour by the same assertions.
package portstest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// LogStore is a ports.LogUploader with a way to read back what it stored.
type LogStore interface {
	ports.LogUploader
	// Stored returns the log stored at key, and whether one is.
	Stored(key string) (string, bool)
}

// RunLogUploaderContract holds the uploader newStore builds to the behaviour
// every ports.LogUploader shares. Each test gets a store of its own, holding no
// log, from newStore.
func RunLogUploaderContract(t *testing.T, newStore func(t *testing.T) LogStore) {
	t.Helper()
	ctx := context.Background()
	const key = "logs/task-executions/sales/analytics/fct_orders/attempt-1.log"

	t.Run("an uploaded log is stored at its key", func(t *testing.T) {
		store := newStore(t)

		require.NoError(t, store.UploadLog(ctx, key, "Running with dbt\nCompleted successfully"))

		got, ok := store.Stored(key)
		require.True(t, ok)
		assert.Equal(t, "Running with dbt\nCompleted successfully", got)
		_, ok = store.Stored("logs/task-executions/sales/analytics/fct_orders/attempt-2.log")
		assert.False(t, ok, "no log is stored at a key nothing was uploaded to")
	})

	t.Run("an empty log is stored", func(t *testing.T) {
		store := newStore(t)

		require.NoError(t, store.UploadLog(ctx, key, ""))

		got, ok := store.Stored(key)
		require.True(t, ok)
		assert.Empty(t, got)
	})

	t.Run("a second upload replaces the log at its key", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.UploadLog(ctx, key, "first"))

		require.NoError(t, store.UploadLog(ctx, key, "second"))

		got, ok := store.Stored(key)
		require.True(t, ok)
		assert.Equal(t, "second", got)
	})

	t.Run("a key that names no object is refused and stores nothing", func(t *testing.T) {
		store := newStore(t)

		for _, bad := range []string{"", "   ", "/" + key} {
			assert.Error(t, store.UploadLog(ctx, bad, "x"), "key %q", bad)
			_, ok := store.Stored(bad)
			assert.False(t, ok, "key %q", bad)
		}
	})
}
