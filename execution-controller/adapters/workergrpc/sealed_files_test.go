//go:build integration

package workergrpc_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// startSealedFiles serves the worker port with the workers' files kept as
// execution-controller keeps them: sealed, in the stack's MinIO. It returns
// the sealed store and the bare client under it.
func startSealedFiles(t *testing.T) (*harness, *sealed.Store, *objectstore.Client) {
	t.Helper()
	minio := objectstoretest.MinIO(t)
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	require.NoError(t, err)
	store := sealed.NewStore(minio, keys)
	h, _, _ := startFilesWith(t, func(ports.FileStore, *objectstoretest.Memory) ports.FileStore {
		return s3adapter.NewFileStore(store)
	})
	return h, store, minio
}

// The worker fetches a file stored sealed as its plaintext, its header
// announcing the plaintext's size, and an output it delivers is stored
// sealed in its tenant's folder.
func TestTheWorkerFetchesASealedFileAsItsPlaintextAndDeliversOneSealed(t *testing.T) {
	h, store, minio := startSealedFiles(t)
	client := h.dial(t, h.register(t, "worker"))
	d := assignWithFiles(t, h.db)
	parseCache := bytes.Repeat([]byte("dbt partial parse "), 200_000)
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)
	require.NoError(t, store.Put(context.Background(), ref, parseCache, "application/octet-stream"))

	header, data := fetch(t, client, d.ID().String(), "parse-cache", "")
	assert.Equal(t, uint64(len(parseCache)), header.GetSize(), "the header announces the plaintext's size")
	assert.Equal(t, parseCache, data, "the worker gets the plaintext")

	manifest := []byte(`{"nodes": {"model.sales.fct_orders": {}}}`)
	require.NoError(t, deliverFile(context.Background(), client, manifestOf(d), manifest))
	stored, err := objectstore.ParseRef(manifestAt)
	require.NoError(t, err)
	raw, err := minio.Get(context.Background(), stored, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, "CSO1", string(raw[:4]), "the delivered output is stored sealed")
	assert.False(t, bytes.Contains(raw, manifest))
	got, err := store.Get(context.Background(), stored, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, manifest, got)
}
