package s3

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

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

// gatedPuts wraps the memory store, which the objectstore contract test holds
// to the client, and makes its Put wait until the test lets it go, so the
// test can hold every writer busy; now, how many Puts wait, tells the test
// when they all do, which no stored state can show while they wait.
type gatedPuts struct {
	FileObjects
	mu      sync.Mutex
	now     int
	release chan struct{}
}

func (g *gatedPuts) Put(ctx context.Context, ref objectstore.Ref, body []byte, contentType string) error {
	g.mu.Lock()
	g.now++
	g.mu.Unlock()
	<-g.release
	g.mu.Lock()
	g.now--
	g.mu.Unlock()
	return g.FileObjects.Put(ctx, ref, body, contentType)
}

// countingReader counts the bytes read through it.
type countingReader struct {
	mu   sync.Mutex
	r    io.Reader
	read int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.mu.Lock()
	c.read += n
	c.mu.Unlock()
	return n, err
}

func (c *countingReader) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.read
}

// An archive of more members than writers is stored with at most
// memberWriters members in memory at once: while every writer is busy, no
// further member's bytes are read from the archive, and every member is
// stored in the end. An invalid member that follows valid ones while their
// writers still run refuses the archive, and every writer that started
// finishes.
func TestTheFileStoreHoldsAtMostItsWritersMembersAtOnce(t *testing.T) {
	const bodyBytes = 4096 // a multiple of the tar block, so a member is its header and its body
	body := strings.Repeat("x", bodyBytes)
	members := make([][2]string, 0, 3*memberWriters)
	for i := range 3 * memberWriters {
		members = append(members, [2]string{fmt.Sprintf("model.sales.m%02d.sql", i), body})
	}
	gated := &gatedPuts{FileObjects: objectstoretest.NewMemory(defaultBucket), release: make(chan struct{})}
	archive := &countingReader{r: bytes.NewReader(tarOf(t, members...))}
	done := make(chan struct{})
	var stored int
	var err error
	go func() {
		defer close(done)
		stored, err = NewFileStore(gated).WriteFolder(context.Background(), compiledFolder, archive)
	}()
	require.Eventually(t, func() bool { gated.mu.Lock(); defer gated.mu.Unlock(); return gated.now == memberWriters },
		5*time.Second, 5*time.Millisecond, "every writer is busy")
	time.Sleep(50 * time.Millisecond)
	const header = 512
	assert.LessOrEqual(t, archive.total(), memberWriters*(header+bodyBytes)+header,
		"while every writer is busy, only the next member's header is read, never its body")
	close(gated.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("WriteFolder did not finish")
	}
	require.NoError(t, err)
	assert.Equal(t, 3*memberWriters, stored)
	for _, m := range members {
		ref, refErr := objectstore.ParseRef(compiledFolder + m[0])
		require.NoError(t, refErr)
		_, statErr := gated.Stat(context.Background(), ref)
		assert.NoError(t, statErr, "member %s is stored", m[0])
	}

	gated = &gatedPuts{FileObjects: objectstoretest.NewMemory(defaultBucket), release: make(chan struct{})}
	done = make(chan struct{})
	go func() {
		defer close(done)
		_, err = NewFileStore(gated).WriteFolder(context.Background(), compiledFolder,
			bytes.NewReader(tarOf(t, [2]string{"a.sql", "x"}, [2]string{"b.sql", "x"}, [2]string{"../c.sql", "x"})))
	}()
	require.Eventually(t, func() bool { gated.mu.Lock(); defer gated.mu.Unlock(); return gated.now == 2 },
		5*time.Second, 5*time.Millisecond, "the valid members' writers run")
	close(gated.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("WriteFolder did not finish once its writers could")
	}
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid)
	for _, name := range []string{"a.sql", "b.sql"} {
		ref, refErr := objectstore.ParseRef(compiledFolder + name)
		require.NoError(t, refErr)
		_, statErr := gated.Stat(context.Background(), ref)
		assert.NoError(t, statErr, "the writer of %s finished before WriteFolder returned", name)
	}
}
