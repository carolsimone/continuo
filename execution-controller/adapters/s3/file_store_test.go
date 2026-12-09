package s3

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const parseCacheURI = "s3://continuo-artifacts/sales/parse-cache/sha256-4be1/partial_parse.msgpack"

func TestTheFileStoreReadsAFileWithItsVersionAndWritesOne(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	store := NewFileStore(mem)
	ctx := context.Background()

	_, _, err := store.Version(ctx, parseCacheURI)
	require.ErrorIs(t, err, ports.ErrFileNotStored)
	_, err = store.Open(ctx, parseCacheURI)
	require.ErrorIs(t, err, ports.ErrFileNotStored)

	require.NoError(t, store.Write(ctx, parseCacheURI, strings.NewReader("cache")))
	version, size, err := store.Version(ctx, parseCacheURI)
	require.NoError(t, err)
	assert.NotEmpty(t, version)
	assert.Equal(t, int64(5), size)
	body, err := store.Open(ctx, parseCacheURI)
	require.NoError(t, err)
	data, _ := io.ReadAll(body)
	_ = body.Close()
	assert.Equal(t, "cache", string(data))

	require.NoError(t, store.Write(ctx, parseCacheURI, strings.NewReader("newer")))
	again, _, err := store.Version(ctx, parseCacheURI)
	require.NoError(t, err)
	assert.NotEqual(t, version, again, "a changed file has another version")
}

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, errors.New("the worker's connection broke") }

// A body that fails stores nothing, and a location that is no object is
// refused.
func TestTheFileStoreStoresNothingOfAFailedBody(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	store := NewFileStore(mem)
	err := store.Write(context.Background(), parseCacheURI, io.MultiReader(strings.NewReader("half"), failing{}))
	require.ErrorContains(t, err, "the worker's connection broke")
	_, _, err = store.Version(context.Background(), parseCacheURI)
	require.ErrorIs(t, err, ports.ErrFileNotStored)
	require.ErrorIs(t, store.Write(context.Background(), "https://elsewhere/x", strings.NewReader("x")), ports.ErrFileLocationInvalid)
	_, _, err = store.Version(context.Background(), "s3://bucket-only")
	require.ErrorIs(t, err, ports.ErrFileLocationInvalid)
	_, err = store.Open(context.Background(), "s3://bucket/")
	require.ErrorIs(t, err, ports.ErrFileLocationInvalid)
}
