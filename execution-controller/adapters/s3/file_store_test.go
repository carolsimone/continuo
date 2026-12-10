package s3

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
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

// tarOf is a tar archive of members, by name, in order.
func tarOf(t *testing.T, members ...[2]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, m := range members {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: m[0], Mode: 0o644, Size: int64(len(m[1])), Typeflag: tar.TypeReg}))
		_, err := tw.Write([]byte(m[1]))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	return buf.Bytes()
}

const compiledFolder = "s3://continuo-artifacts/sales/rel-1/compiled/"

// An archive written to a folder is kept as one object per member, under the
// member's name, which a validation reads as the node's compiled SQL.
func TestTheFileStoreKeepsEachMemberOfAnArchiveAsAnObjectOfItsOwn(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	store := NewFileStore(mem)
	ctx := context.Background()

	stored, err := store.WriteFolder(ctx, compiledFolder, bytes.NewReader(tarOf(t,
		[2]string{"model.sales.fct_orders.sql", "select 1"},
		[2]string{"model.sales.scores.py", "def model(dbt, session): ..."},
		[2]string{"model.sales.café.sql", "select 'é'"})))

	require.NoError(t, err)
	assert.Equal(t, 3, stored)
	for name, want := range map[string]string{
		"model.sales.fct_orders.sql": "select 1", "model.sales.scores.py": "def model(dbt, session): ...", "model.sales.café.sql": "select 'é'",
	} {
		body, err := store.Open(ctx, compiledFolder+name)
		require.NoError(t, err, name)
		got, _ := io.ReadAll(body)
		_ = body.Close()
		assert.Equal(t, want, string(got), name)
	}

	none, err := store.WriteFolder(ctx, compiledFolder, bytes.NewReader(tarOf(t)))
	require.NoError(t, err)
	assert.Zero(t, none, "an empty archive keeps nothing")
}

// A member that is no plain file name, or no regular file, makes the archive
// invalid, which trying again cannot fix; a folder that does not end in / is
// no folder; and a store that fails is an error to try again.
func TestTheFileStoreRefusesAnArchiveWhoseMemberIsNoPlainFile(t *testing.T) {
	ctx := context.Background()
	for name, member := range map[string]string{
		"a path":           "models/x.sql",
		"a climb":          "../x.sql",
		"no name":          "",
		"a control":        "x\x01.sql",
		"the folder":       ".",
		"its parent":       "..",
		"a backslash path": `models\x.sql`,
	} {
		t.Run(name, func(t *testing.T) {
			store := NewFileStore(objectstoretest.NewMemory(defaultBucket))
			var buf bytes.Buffer
			tw := tar.NewWriter(&buf)
			require.NoError(t, tw.WriteHeader(&tar.Header{Name: member, Mode: 0o644, Size: 1, Typeflag: tar.TypeReg}))
			_, _ = tw.Write([]byte("x"))
			require.NoError(t, tw.Close())
			_, err := store.WriteFolder(ctx, compiledFolder, &buf)
			require.ErrorIs(t, err, ports.ErrFileArchiveInvalid)
		})
	}

	store := NewFileStore(objectstoretest.NewMemory(defaultBucket))
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "link.sql", Linkname: "/etc/passwd", Typeflag: tar.TypeSymlink}))
	require.NoError(t, tw.Close())
	_, err := store.WriteFolder(ctx, compiledFolder, &buf)
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid, "a link is no regular file")

	_, err = store.WriteFolder(ctx, compiledFolder, strings.NewReader("not a tar archive at all, but text long enough to need a header"))
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid)

	_, err = store.WriteFolder(ctx, "s3://continuo-artifacts/sales/rel-1/compiled", bytes.NewReader(tarOf(t, [2]string{"a.sql", "x"})))
	require.ErrorIs(t, err, ports.ErrFileLocationInvalid)

	mem := objectstoretest.NewMemory(defaultBucket)
	ref, err := objectstore.ParseRef(compiledFolder + "a.sql")
	require.NoError(t, err)
	mem.FailPut(ref, errors.New("store down"))
	_, err = NewFileStore(mem).WriteFolder(ctx, compiledFolder, bytes.NewReader(tarOf(t, [2]string{"a.sql", "x"})))
	require.ErrorContains(t, err, "store down")
	require.NotErrorIs(t, err, ports.ErrFileArchiveInvalid)
}
