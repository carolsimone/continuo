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

	_, _, _, err := store.Version(ctx, parseCacheURI)
	require.ErrorIs(t, err, ports.ErrFileNotStored)
	_, err = store.Open(ctx, parseCacheURI)
	require.ErrorIs(t, err, ports.ErrFileNotStored)

	require.NoError(t, store.Write(ctx, parseCacheURI, strings.NewReader("cache"), ""))
	version, size, _, err := store.Version(ctx, parseCacheURI)
	require.NoError(t, err)
	assert.NotEmpty(t, version)
	assert.Equal(t, int64(5), size)
	body, err := store.Open(ctx, parseCacheURI)
	require.NoError(t, err)
	data, _ := io.ReadAll(body)
	_ = body.Close()
	assert.Equal(t, "cache", string(data))

	require.NoError(t, store.Write(ctx, parseCacheURI, strings.NewReader("newer"), ""))
	again, _, _, err := store.Version(ctx, parseCacheURI)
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
	err := store.Write(context.Background(), parseCacheURI, io.MultiReader(strings.NewReader("half"), failing{}), "")
	require.ErrorContains(t, err, "the worker's connection broke")
	_, _, _, err = store.Version(context.Background(), parseCacheURI)
	require.ErrorIs(t, err, ports.ErrFileNotStored)
	require.ErrorIs(t, store.Write(context.Background(), "https://elsewhere/x", strings.NewReader("x"), ""), ports.ErrFileLocationInvalid)
	_, _, _, err = store.Version(context.Background(), "s3://bucket-only")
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

	stored, err := store.WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(tarOf(t,
		[2]string{"model.sales.fct_orders.sql", "select 1"},
		[2]string{"model.sales.scores.py", "def model(dbt, session): ..."},
		[2]string{"model.sales.café.sql", "select 'é'"})), nil)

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

	none, err := store.WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(tarOf(t)), nil)
	require.NoError(t, err)
	assert.Zero(t, none, "an empty archive keeps nothing")
}

// The stamp the worker made of a file is kept beside it, as the object's
// metadata, and goes with it: a file written again without a stamp has none,
// and each member of an archive keeps its own.
func TestTheFileStoreKeepsEachStampBesideItsFile(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	store := NewFileStore(mem)
	ctx := context.Background()

	require.NoError(t, store.Write(ctx, parseCacheURI, strings.NewReader("cache"), "4be1stamp"))
	_, _, stamp, err := store.Version(ctx, parseCacheURI)
	require.NoError(t, err)
	assert.Equal(t, "4be1stamp", stamp)
	ref, err := objectstore.ParseRef(parseCacheURI)
	require.NoError(t, err)
	v, err := mem.Stat(ctx, ref)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"continuo-stamp": "4be1stamp"}, v.Metadata, "the stamp is the object's metadata")

	require.NoError(t, store.Write(ctx, parseCacheURI, strings.NewReader("planted"), ""))
	_, _, stamp, err = store.Version(ctx, parseCacheURI)
	require.NoError(t, err)
	assert.Empty(t, stamp, "a file written again without a stamp keeps none of the earlier one")

	_, err = store.WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(tarOf(t,
		[2]string{"model.sales.fct_orders.sql", "select 1"},
		[2]string{"model.sales.dim.sql", "select 2"})), map[string]string{"model.sales.fct_orders.sql": "s-orders"})
	require.NoError(t, err)
	for name, want := range map[string]string{"model.sales.fct_orders.sql": "s-orders", "model.sales.dim.sql": ""} {
		_, _, stamp, err := store.Version(ctx, compiledFolder+name)
		require.NoError(t, err)
		assert.Equal(t, want, stamp, name)
	}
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
			_, err := store.WriteFolder(ctx, "acme", compiledFolder, &buf, nil)
			require.ErrorIs(t, err, ports.ErrFileArchiveInvalid)
		})
	}

	store := NewFileStore(objectstoretest.NewMemory(defaultBucket))
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "link.sql", Linkname: "/etc/passwd", Typeflag: tar.TypeSymlink}))
	require.NoError(t, tw.Close())
	_, err := store.WriteFolder(ctx, "acme", compiledFolder, &buf, nil)
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid, "a link is no regular file")

	_, err = store.WriteFolder(ctx, "acme", compiledFolder, strings.NewReader("not a tar archive at all, but text long enough to need a header"), nil)
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid)

	_, err = store.WriteFolder(ctx, "acme", "s3://continuo-artifacts/sales/rel-1/compiled", bytes.NewReader(tarOf(t, [2]string{"a.sql", "x"})), nil)
	require.ErrorIs(t, err, ports.ErrFileLocationInvalid)

	mem := objectstoretest.NewMemory(defaultBucket)
	ref, err := objectstore.ParseRef(compiledFolder + "a.sql")
	require.NoError(t, err)
	mem.FailPut(ref, errors.New("store down"))
	_, err = NewFileStore(mem).WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(tarOf(t, [2]string{"a.sql", "x"})), nil)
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

func (g *gatedPuts) Put(ctx context.Context, ref objectstore.Ref, body []byte, contentType string, opts ...objectstore.WriteOption) error {
	g.mu.Lock()
	g.now++
	g.mu.Unlock()
	<-g.release
	g.mu.Lock()
	g.now--
	g.mu.Unlock()
	return g.FileObjects.Put(ctx, ref, body, contentType, opts...)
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
		stored, err = NewFileStore(gated).WriteFolder(context.Background(), "acme", compiledFolder, archive, nil)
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
		_, err = NewFileStore(gated).WriteFolder(context.Background(), "acme", compiledFolder,
			bytes.NewReader(tarOf(t, [2]string{"a.sql", "x"}, [2]string{"b.sql", "x"}, [2]string{"../c.sql", "x"})), nil)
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

// An archive that ends at a member boundary with no end markers is cut short,
// and data after the end markers is no part of an archive: both are refused.
// The zero padding an archive writer adds after its end markers is accepted.
func TestTheFileStoreRefusesAnArchiveCutShortOrWithDataAfterItsEnd(t *testing.T) {
	ctx := context.Background()
	whole := tarOf(t, [2]string{"a.sql", "select 1"}, [2]string{"b.sql", "select 2"})
	for name, body := range map[string][]byte{
		"cut at a member boundary":        whole[:len(whole)-endMarkerBytes],
		"cut after one end marker":        whole[:len(whole)-endMarkerBytes/2],
		"cut inside the member's padding": whole[:len(whole)-endMarkerBytes-100],
		"data after the end":              append(append([]byte{}, whole...), []byte("more")...),
		"data after the padding":          append(append(append([]byte{}, whole...), make([]byte, 600)...), 1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewFileStore(objectstoretest.NewMemory(defaultBucket)).WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(body), nil)
			require.ErrorIs(t, err, ports.ErrFileArchiveInvalid)
		})
	}
	long := strings.Repeat("n", 120) + ".sql"
	withLongName := tarOf(t, [2]string{"a.sql", "select 1"}, [2]string{long, "select 2"})
	record := []byte("path=" + long + "\n")
	at := bytes.Index(withLongName, record)
	require.Positive(t, at, "the long name is kept in an extended header")
	cut := (at + len(record) + 511) / 512 * 512
	_, err := NewFileStore(objectstoretest.NewMemory(defaultBucket)).WriteFolder(ctx, "acme", compiledFolder,
		bytes.NewReader(withLongName[:cut]), nil)
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid, "an archive cut after a member's extended header is refused")
	crafted := append(append(whole[:len(whole)-endMarkerBytes:len(whole)-endMarkerBytes], longNameHeader(t, 1024)...),
		make([]byte, 1024)...)
	_, err = NewFileStore(objectstoretest.NewMemory(defaultBucket)).WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(crafted), nil)
	require.ErrorIs(t, err, ports.ErrFileArchiveInvalid, "a long-name record of zeros with no member after it is refused")
	padded := append(append([]byte{}, whole...), make([]byte, 8192)...)
	stored, err := NewFileStore(objectstoretest.NewMemory(defaultBucket)).WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(padded), nil)
	require.NoError(t, err)
	assert.Equal(t, 2, stored)
	stored, err = NewFileStore(objectstoretest.NewMemory(defaultBucket)).WriteFolder(ctx, "acme", compiledFolder, bytes.NewReader(withLongName), nil)
	require.NoError(t, err)
	assert.Equal(t, 2, stored, "a whole archive with an extended header is kept")
}

// longNameHeader is the header block of a GNU long-name record of size
// bytes, the record that names the member after it.
func longNameHeader(t *testing.T, size int) []byte {
	t.Helper()
	block := tarOf(t, [2]string{"././@LongLink", strings.Repeat("x", size)})[:512]
	block[156] = tar.TypeGNULongName
	copy(block[148:156], "        ")
	sum := 0
	for _, b := range block {
		sum += int(b)
	}
	copy(block[148:156], fmt.Sprintf("%06o\x00 ", sum))
	return block
}

// brokenAfter reads n bytes of r, then fails as a connection that broke.
type brokenAfter struct {
	r io.Reader
	n int
}

var errConnectionBroke = errors.New("the worker's connection broke")

func (b *brokenAfter) Read(p []byte) (int, error) {
	if b.n <= 0 {
		return 0, errConnectionBroke
	}
	if len(p) > b.n {
		p = p[:b.n]
	}
	n, err := b.r.Read(p)
	b.n -= n
	return n, err
}

// A delivery whose connection breaks halfway, in a header, a member or the
// padding after the end markers, is an error to try again, never an archive
// refused for good.
func TestTheFileStoreTriesAgainAnArchiveWhoseDeliveryBroke(t *testing.T) {
	whole := tarOf(t, [2]string{"a.sql", strings.Repeat("x", 4096)}, [2]string{"b.sql", "select 2"})
	padded := append(append([]byte{}, whole...), make([]byte, 4096)...)
	for _, at := range []int{100, 1024, 5000, len(whole) + 1000} {
		_, err := NewFileStore(objectstoretest.NewMemory(defaultBucket)).WriteFolder(context.Background(), "acme", compiledFolder,
			&brokenAfter{r: bytes.NewReader(padded), n: at}, nil)
		require.ErrorIs(t, err, errConnectionBroke, "broken after %d bytes", at)
		require.NotErrorIs(t, err, ports.ErrFileArchiveInvalid, "broken after %d bytes", at)
	}
}

// Archives delivered at once share one budget of member bytes held in
// memory, so concurrent compiles cannot hold more than it together.
func TestConcurrentArchivesShareOneMemoryBudget(t *testing.T) {
	const bodyBytes = 4096
	body := strings.Repeat("x", bodyBytes)
	gated := &gatedPuts{FileObjects: objectstoretest.NewMemory(defaultBucket), release: make(chan struct{})}
	store := NewFileStore(gated)
	store.budget = newByteBudget(3 * bodyBytes)
	archive := func(prefix string) []byte {
		var members [][2]string
		for i := range 5 {
			members = append(members, [2]string{fmt.Sprintf("%s%d.sql", prefix, i), body})
		}
		return tarOf(t, members...)
	}
	errs := make(chan error, 2)
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(gated.release) }) })
	for _, prefix := range []string{"a", "b"} {
		go func() {
			_, err := store.WriteFolder(context.Background(), "acme", compiledFolder, bytes.NewReader(archive(prefix)), nil)
			errs <- err
		}()
	}
	require.Eventually(t, func() bool { gated.mu.Lock(); defer gated.mu.Unlock(); return gated.now == 3 },
		5*time.Second, 5*time.Millisecond, "the budget's three members are being stored")
	time.Sleep(50 * time.Millisecond)
	gated.mu.Lock()
	assert.Equal(t, 3, gated.now, "no member beyond the shared budget is held while it is spent")
	gated.mu.Unlock()
	once.Do(func() { close(gated.release) })
	for range 2 {
		select {
		case err := <-errs:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("WriteFolder did not finish")
		}
	}
	for _, prefix := range []string{"a", "b"} {
		for i := range 5 {
			ref, err := objectstore.ParseRef(fmt.Sprintf("%s%s%d.sql", compiledFolder, prefix, i))
			require.NoError(t, err)
			_, err = gated.Stat(context.Background(), ref)
			assert.NoError(t, err)
		}
	}
}

// A member waiting for more of the budget than is free is not overtaken by
// smaller members that come after it, so a large member of one archive is
// never kept waiting by the small members of others.
func TestTheBudgetServesItsWaitersInTurn(t *testing.T) {
	ctx := context.Background()
	budget := newByteBudget(10)
	held, err := budget.acquire(ctx, "acme", 5)
	require.NoError(t, err)
	large := make(chan error, 1)
	go func() { _, err := budget.acquire(ctx, "acme", 10); large <- err }()
	require.Eventually(t, func() bool { return waitersOf(budget) == 1 }, 5*time.Second, time.Millisecond,
		"the large member waits")

	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = budget.acquire(short, "acme", 1)
	require.ErrorIs(t, err, context.DeadlineExceeded, "a small member waits behind the large one")

	budget.release("acme", held)
	select {
	case err := <-large:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the large member never got the budget")
	}
}

// The tenants waiting for the budget are served in turn, the one holding the
// least of it first: while acme's archives hold the whole budget and more of
// acme's members wait, the bytes acme gives back go first to the member of
// globex that waits, so acme's large archives never keep globex's waiting
// behind every member of theirs.
func TestTheBudgetServesTheTenantHoldingTheLeastFirst(t *testing.T) {
	ctx := context.Background()
	budget := newByteBudget(10)
	first, err := budget.acquire(ctx, "acme", 5)
	require.NoError(t, err)
	_, err = budget.acquire(ctx, "acme", 5)
	require.NoError(t, err)

	acme := make(chan error, 1)
	go func() { _, err := budget.acquire(ctx, "acme", 5); acme <- err }()
	require.Eventually(t, func() bool { return waitersOf(budget) == 1 }, 5*time.Second, time.Millisecond)
	globex := make(chan error, 1)
	go func() { _, err := budget.acquire(ctx, "globex", 5); globex <- err }()
	require.Eventually(t, func() bool { return waitersOf(budget) == 2 }, 5*time.Second, time.Millisecond,
		"globex's member waits behind acme's")

	budget.release("acme", first)
	select {
	case err := <-globex:
		require.NoError(t, err, "globex, holding none of the budget, is served before acme")
	case <-acme:
		t.Fatal("acme's member took the bytes while globex, holding none, waited")
	case <-time.After(5 * time.Second):
		t.Fatal("no waiter was served")
	}
	select {
	case <-acme:
		t.Fatal("acme's member got bytes the budget no longer had")
	case <-time.After(50 * time.Millisecond):
	}
}

// A member that arrives when its tenant holds the least of the budget is
// served at once while its bytes are free, though another tenant's larger
// member waits for more than is free.
func TestTheBudgetServesAnArrivalAtOnceWhenItsTenantHoldsTheLeast(t *testing.T) {
	ctx := context.Background()
	budget := newByteBudget(64)
	_, err := budget.acquire(ctx, "acme", 48)
	require.NoError(t, err)
	go func() { _, _ = budget.acquire(ctx, "acme", 32) }()
	require.Eventually(t, func() bool { return waitersOf(budget) == 1 }, 5*time.Second, time.Millisecond)

	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	n, err := budget.acquire(short, "globex", 8)
	require.NoError(t, err, "globex holds none of the budget and its 8 bytes are free")
	assert.Equal(t, int64(8), n)
}

// pacedArchive is an archive delivered over its tenant's file rate: its
// first member's header reads at once, and every byte after it only once
// Ahead let it move, which waits until gate closes.
type pacedArchive struct {
	r    io.Reader
	gate chan struct{}
	read int64
	paid int64
}

func (p *pacedArchive) Ahead(ctx context.Context, n int64) error {
	select {
	case <-p.gate:
		p.paid += n
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *pacedArchive) Read(b []byte) (int, error) {
	if p.read >= 512 && p.read-512 >= p.paid {
		<-p.gate
	}
	n, err := p.r.Read(b)
	p.read += int64(n)
	return n, err
}

var _ ports.PacedReader = (*pacedArchive)(nil)

// An archive whose tenant waits for its file rate holds none of the memory
// budget while it waits: another tenant's archive is stored meanwhile, and
// the waiting archive is stored once its bytes may move.
func TestAnArchiveWaitingForItsQuotaHoldsNoneOfTheBudget(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	store := NewFileStore(mem)
	slow := &pacedArchive{r: bytes.NewReader(tarOf(t, [2]string{"big.sql", strings.Repeat("b", 60<<20)})), gate: make(chan struct{})}
	var once sync.Once
	open := func() { once.Do(func() { close(slow.gate) }) }
	t.Cleanup(open)
	slowDone := make(chan error, 1)
	go func() {
		_, err := store.WriteFolder(context.Background(), "acme", compiledFolder, slow, nil)
		slowDone <- err
	}()
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stored, err := store.WriteFolder(ctx, "globex", compiledFolder, bytes.NewReader(tarOf(t, [2]string{"small.sql", strings.Repeat("s", 8<<20)})), nil)
	require.NoError(t, err, "globex's archive is not kept waiting by acme's, which waits for its quota")
	assert.Equal(t, 1, stored)

	open()
	select {
	case err := <-slowDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("acme's archive was never stored once its bytes could move")
	}
	ref, err := objectstore.ParseRef(compiledFolder + "big.sql")
	require.NoError(t, err)
	_, err = mem.Stat(context.Background(), ref)
	assert.NoError(t, err, "acme's member is stored")
}

// waitersOf is how many members wait for budget.
func waitersOf(budget *byteBudget) int {
	budget.mu.Lock()
	defer budget.mu.Unlock()
	return len(budget.waiting)
}

// A waiter that gives up leaves the queue, and the waiters after it are
// served.
func TestAWaiterThatGivesUpLeavesTheQueue(t *testing.T) {
	ctx := context.Background()
	budget := newByteBudget(10)
	held, err := budget.acquire(ctx, "acme", 10)
	require.NoError(t, err)
	short, cancel := context.WithCancel(ctx)
	gaveUp := make(chan error, 1)
	go func() { _, err := budget.acquire(short, "acme", 10); gaveUp <- err }()
	require.Eventually(t, func() bool { return waitersOf(budget) == 1 }, 5*time.Second, time.Millisecond)
	served := make(chan error, 1)
	go func() { _, err := budget.acquire(ctx, "globex", 4); served <- err }()
	require.Eventually(t, func() bool { return waitersOf(budget) == 2 }, 5*time.Second, time.Millisecond)

	cancel()
	select {
	case err := <-gaveUp:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter whose context ended never gave up")
	}
	budget.release("acme", held)
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter after the one that gave up was never served")
	}
	assert.Zero(t, waitersOf(budget))
}
