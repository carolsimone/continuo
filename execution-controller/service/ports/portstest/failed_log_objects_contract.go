package portstest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// StoredObjects is a ports.FailedLogObjects with a way to set and read what
// it holds: Put stores an object at address, and Stored reports whether one
// is there.
type StoredObjects interface {
	ports.FailedLogObjects
	Put(t *testing.T, address string)
	Stored(t *testing.T, address string) bool
}

// RunFailedLogObjectsContract holds the objects newObjects builds to the
// behaviour every ports.FailedLogObjects shares. Each test gets objects of
// its own, holding none, from newObjects.
func RunFailedLogObjectsContract(t *testing.T, newObjects func(t *testing.T) StoredObjects) {
	t.Helper()
	ctx := context.Background()

	t.Run("an object is deleted by its bare key or its s3 URI, and no other with it", func(t *testing.T) {
		o := newObjects(t)
		for _, a := range []string{"logs/task-executions/shop/public/orders/a.log", "s3://other/logs/b.log", "logs/task-executions/shop/public/orders/c.log"} {
			o.Put(t, a)
		}

		require.NoError(t, o.Delete(ctx, "logs/task-executions/shop/public/orders/a.log"))
		require.NoError(t, o.Delete(ctx, "s3://other/logs/b.log"))

		assert.False(t, o.Stored(t, "logs/task-executions/shop/public/orders/a.log"))
		assert.False(t, o.Stored(t, "s3://other/logs/b.log"))
		assert.True(t, o.Stored(t, "logs/task-executions/shop/public/orders/c.log"))
	})

	t.Run("an object that is already gone is no error", func(t *testing.T) {
		o := newObjects(t)

		assert.NoError(t, o.Delete(ctx, "logs/task-executions/gone.log"))
	})

	t.Run("an address that names no object is refused as one", func(t *testing.T) {
		o := newObjects(t)

		for _, a := range []string{"https://elsewhere/x.log", "/rooted.log", "", "s3://", "s3://bucket-only"} {
			assert.ErrorIs(t, o.Delete(ctx, a), ports.ErrInvalidObjectAddress, a)
		}
	})

	t.Run("Validate tells an address that names an object from one that names none, and deletes nothing", func(t *testing.T) {
		o := newObjects(t)
		o.Put(t, "logs/task-executions/kept.log")

		assert.NoError(t, o.Validate("logs/task-executions/kept.log"))
		assert.NoError(t, o.Validate("s3://other/logs/b.log"))
		for _, a := range []string{"https://elsewhere/x.log", "/rooted.log", "", "s3://", "s3://bucket-only"} {
			assert.ErrorIs(t, o.Validate(a), ports.ErrInvalidObjectAddress, a)
		}
		assert.True(t, o.Stored(t, "logs/task-executions/kept.log"))
	})
}
