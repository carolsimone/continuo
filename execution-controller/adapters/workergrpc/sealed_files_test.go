//go:build integration

package workergrpc_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
)

// startSealedFiles serves the worker port with the workers' files kept as
// execution-controller keeps them: sealed, in the stack's MinIO. It returns
// the sealed store and the bare client under it.
func startSealedFiles(t *testing.T) (*harness, *sealed.Store, objectstore.ReadWriter) {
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
	deliverCtx, cancelDeliver := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelDeliver()
	require.NoError(t, deliverFile(deliverCtx, client, manifestOf(d), manifest))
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

// A file stored at a sealed key whose bytes do not open with its tenant's
// key, told by its size or by its first part, is refused, so the worker
// fails the input at once instead of fetching it again.
func TestAFetchedFileThatDoesNotOpenIsRefused(t *testing.T) {
	for name, raw := range map[string][]byte{
		"bytes that are no sealed file":  bytes.Repeat([]byte("x"), 100),
		"a size no sealed file can have": []byte("short"),
	} {
		t.Run(name, func(t *testing.T) {
			h, _, minio := startSealedFiles(t)
			client := h.dial(t, h.register(t, "worker"))
			d := assignWithFiles(t, h.db)
			ref, err := objectstore.ParseRef(parseCacheAt)
			require.NoError(t, err)
			require.NoError(t, minio.Put(context.Background(), ref, raw, "application/octet-stream"))

			header, data := fetch(t, client, d.ID().String(), "parse-cache", "")
			assert.Contains(t, header.GetRefused(), "does not open with its tenant's key")
			assert.Empty(t, data)
		})
	}
}

// A sealed file whose later part does not open reaches the worker up to that
// part, and its answer ends DATA_LOSS.
func TestAFetchedFileThatStopsOpeningEndsInDataLoss(t *testing.T) {
	h, store, minio := startSealedFiles(t)
	client := h.dial(t, h.register(t, "worker"))
	d := assignWithFiles(t, h.db)
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)
	plain := bytes.Repeat([]byte("p"), 2*sealed.SegmentPlainBytes+10)
	require.NoError(t, store.Put(context.Background(), ref, plain, "application/octet-stream"))
	raw, err := minio.Get(context.Background(), ref, 1<<24)
	require.NoError(t, err)
	raw[sealed.HeaderBytes+sealed.SegmentBytes+5] ^= 1
	require.NoError(t, minio.Put(context.Background(), ref, raw, "application/octet-stream"))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	down, err := client.Fetch(ctx, &workerv1.FetchRequest{Attempt: d.ID().String(), File: "parse-cache"})
	require.NoError(t, err)
	first, err := down.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(len(plain)), first.GetHeader().GetSize())
	var data []byte
	for {
		chunk, err := down.Recv()
		if err != nil {
			assert.Equal(t, codes.DataLoss, status.Code(err), "%v", err)
			break
		}
		data = append(data, chunk.GetData()...)
	}
	assert.Equal(t, plain[:sealed.SegmentPlainBytes], data, "the worker gets the parts that open")
}
