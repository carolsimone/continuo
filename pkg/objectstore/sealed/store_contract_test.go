package sealed_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// runStoreContract holds a sealed.Store over the store newInner returns to
// the wrapper's contract: TestTheSealedStoreOverMemory runs it over
// objectstoretest.Memory and TestTheSealedStoreOverMinIO over a real MinIO,
// with the same assertions.
func runStoreContract(t *testing.T, newInner func(t *testing.T) sealed.Inner) {
	ctx := context.Background()
	// folder is a folder of the tenant acme's projects, a sealed folder, that
	// no other run writes.
	folder := func(t *testing.T) string {
		b := make([]byte, 8)
		_, _ = rand.Read(b)
		return "tenants/acme/projects/contract-" + hex.EncodeToString(b) + "/"
	}
	setup := func(t *testing.T) (*sealed.Store, sealed.Inner, string) {
		inner := newInner(t)
		return sealed.NewStore(inner, keysOf(t, 1)), inner, folder(t)
	}

	t.Run("a file put reads back, stored sealed, its stamp beside it", func(t *testing.T) {
		store, inner, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "manifest.json"}
		body := plainOf(1000)
		require.NoError(t, store.Put(ctx, ref, body, "application/json", objectstore.WithMetadata(map[string]string{"continuo-stamp": "s1"})))

		got, err := store.Get(ctx, ref, int64(len(body)))
		require.NoError(t, err)
		assert.Equal(t, body, got)
		raw, err := inner.Get(ctx, ref, 1<<20)
		require.NoError(t, err)
		assert.Equal(t, "CSO1", string(raw[:4]), "the stored object is a sealed object")
		assert.Equal(t, sealed.SealedSize(int64(len(body))), int64(len(raw)))
		assert.False(t, bytes.Contains(raw, body[:32]), "none of the file shows in the stored object")
		v, err := store.Stat(ctx, ref)
		require.NoError(t, err)
		assert.Equal(t, int64(len(body)), v.Size, "Stat tells the file's own size")
		assert.Equal(t, "s1", v.Metadata["continuo-stamp"])
	})

	t.Run("a file written in pieces streams back", func(t *testing.T) {
		store, _, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "partial_parse.msgpack"}
		body := plainOf(3*sealed.SegmentPlainBytes + 123)
		w, err := store.OpenWriter(ctx, ref, "application/octet-stream", objectstore.WithMetadata(map[string]string{"continuo-stamp": "s2"}))
		require.NoError(t, err)
		for _, piece := range [][]byte{body[:10], body[10:100_000], body[100_000:]} {
			_, err := w.Write(piece)
			require.NoError(t, err)
		}
		require.NoError(t, w.Close())

		r, err := store.GetStream(ctx, ref)
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.NoError(t, r.Close())
		assert.Equal(t, body, got)
		v, err := store.Stat(ctx, ref)
		require.NoError(t, err)
		assert.Equal(t, int64(len(body)), v.Size)
		assert.Equal(t, "s2", v.Metadata["continuo-stamp"])
	})

	t.Run("an aborted writer stores nothing", func(t *testing.T) {
		store, _, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "aborted.json"}
		w, err := store.OpenWriter(ctx, ref, "application/json")
		require.NoError(t, err)
		_, err = w.Write([]byte("half"))
		require.NoError(t, err)
		require.NoError(t, w.Abort())
		_, err = store.Stat(ctx, ref)
		assert.ErrorIs(t, err, objectstore.ErrNotFound)
	})

	t.Run("a read over its limit is refused", func(t *testing.T) {
		store, _, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "log.log"}
		require.NoError(t, store.Put(ctx, ref, plainOf(100), "text/plain"))
		_, err := store.Get(ctx, ref, 99)
		assert.ErrorIs(t, err, objectstore.ErrTooLarge)
		got, err := store.Get(ctx, ref, 100)
		require.NoError(t, err)
		assert.Len(t, got, 100)
	})

	t.Run("an unusable read limit is refused, as the client refuses it", func(t *testing.T) {
		store, _, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "log.log"}
		require.NoError(t, store.Put(ctx, ref, plainOf(100), "text/plain"))
		for _, limit := range []int64{0, -1, math.MaxInt64} {
			_, err := store.Get(ctx, ref, limit)
			assert.ErrorContains(t, err, "is not usable", "limit %d", limit)
		}
	})

	t.Run("a missing file is not found", func(t *testing.T) {
		store, _, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "missing.json"}
		_, err := store.Get(ctx, ref, 10)
		assert.ErrorIs(t, err, objectstore.ErrNotFound)
		_, err = store.GetStream(ctx, ref)
		assert.ErrorIs(t, err, objectstore.ErrNotFound)
		_, err = store.Stat(ctx, ref)
		assert.ErrorIs(t, err, objectstore.ErrNotFound)
	})

	t.Run("a changed or moved object is unreadable", func(t *testing.T) {
		store, inner, dir := setup(t)
		ref := objectstore.Ref{Key: dir + "run-result.json"}
		require.NoError(t, store.Put(ctx, ref, plainOf(300), "application/json"))
		raw, err := inner.Get(ctx, ref, 1<<20)
		require.NoError(t, err)

		changed := bytes.Clone(raw)
		changed[len(changed)-1] ^= 1
		require.NoError(t, inner.Put(ctx, ref, changed, "application/octet-stream"))
		_, err = store.Get(ctx, ref, 1<<20)
		assert.ErrorIs(t, err, sealed.ErrUnreadable)
		r, err := store.GetStream(ctx, ref)
		require.NoError(t, err)
		_, err = io.ReadAll(r)
		assert.ErrorIs(t, err, sealed.ErrUnreadable)
		_ = r.Close()

		moved := objectstore.Ref{Key: dir + "elsewhere.json"}
		require.NoError(t, inner.Put(ctx, moved, raw, "application/octet-stream"))
		_, err = store.Get(ctx, moved, 1<<20)
		assert.ErrorIs(t, err, sealed.ErrUnreadable)
	})

	t.Run("a key outside the sealed folders is kept as it is", func(t *testing.T) {
		store, inner, dir := setup(t)
		suffix := strings.TrimPrefix(dir, "tenants/acme/projects/")
		for _, key := range []string{"contract/" + suffix + "odcs-bundle.json", "tenants/acme/topologies/" + suffix + "topology.json"} {
			ref := objectstore.Ref{Key: key}
			body := []byte(`{"plain": true}`)
			require.NoError(t, store.Put(ctx, ref, body, "application/json"))
			raw, err := inner.Get(ctx, ref, 1<<20)
			require.NoError(t, err)
			assert.Equal(t, body, raw, "%s is stored as written", key)
			got, err := store.Get(ctx, ref, 1<<20)
			require.NoError(t, err)
			assert.Equal(t, body, got)
			v, err := store.Stat(ctx, ref)
			require.NoError(t, err)
			assert.Equal(t, int64(len(body)), v.Size)

			streamed := objectstore.Ref{Key: key + ".streamed"}
			w, err := store.OpenWriter(ctx, streamed, "application/json")
			require.NoError(t, err)
			_, err = w.Write(body)
			require.NoError(t, err)
			require.NoError(t, w.Close())
			r, err := store.GetStream(ctx, streamed)
			require.NoError(t, err)
			got, err = io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			assert.Equal(t, body, got)
			raw, err = inner.Get(ctx, streamed, 1<<20)
			require.NoError(t, err)
			assert.Equal(t, body, raw)
		}
	})

	t.Run("a key in the tenants' folder that names no tenant is refused", func(t *testing.T) {
		store, _, dir := setup(t)
		key := "tenants//logs/task-executions/" + strings.TrimPrefix(dir, "tenants/acme/projects/") + "d1.log"
		ref := objectstore.Ref{Key: key}
		require.ErrorIs(t, store.Put(ctx, ref, []byte("a log"), "text/plain"), tenantfiles.ErrNotATenantKey)
		_, err := store.OpenWriter(ctx, ref, "text/plain")
		require.ErrorIs(t, err, tenantfiles.ErrNotATenantKey)
		_, err = store.Get(ctx, ref, 1<<20)
		require.ErrorIs(t, err, tenantfiles.ErrNotATenantKey)
		_, err = store.GetStream(ctx, ref)
		require.ErrorIs(t, err, tenantfiles.ErrNotATenantKey)
		_, err = store.Stat(ctx, ref)
		require.ErrorIs(t, err, tenantfiles.ErrNotATenantKey)
	})

	t.Run("delete and delete by prefix remove sealed objects", func(t *testing.T) {
		store, _, dir := setup(t)
		one, two := objectstore.Ref{Key: dir + "seed-checks/a.json"}, objectstore.Ref{Key: dir + "seed-checks/b.json"}
		require.NoError(t, store.Put(ctx, one, []byte("{}"), "application/json"))
		require.NoError(t, store.Put(ctx, two, []byte("{}"), "application/json"))
		require.NoError(t, store.Delete(ctx, one))
		_, err := store.Stat(ctx, one)
		assert.ErrorIs(t, err, objectstore.ErrNotFound)
		require.NoError(t, store.DeletePrefix(ctx, dir+"seed-checks/"))
		_, err = store.Stat(ctx, two)
		assert.ErrorIs(t, err, objectstore.ErrNotFound)
	})
}
