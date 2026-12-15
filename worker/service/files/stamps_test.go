package files_test

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/recipe"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/files"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The names the compile of release rel-42 of project sales stamps its files
// under, which the recipes that read them name.
var (
	parseCacheName = recipe.StampName{Path: "sales/parse-cache/sha256-4be1/partial_parse.msgpack"}
	compiledName   = recipe.StampName{Release: "rel-42", Path: "sales/compiled/model.sales.fct_orders.sql"}
)

// stampOf is the stamp s makes of body under name.
func stampOf(t testing.TB, s stamp.Stamper, name recipe.StampName, body []byte) string {
	t.Helper()
	got, err := s.Make(name, bytes.NewReader(body))
	require.NoError(t, err)
	return got
}

// stampedParseCache is the link of a dbt task's pod to its parse cache, which
// the dbt container reads with the warehouse Secret.
func (f *fixture) stampedParseCache(job string) string {
	return f.links.Token(filelink.Link{Job: job, Attempt: "attempt-" + job, File: "parse-cache",
		CacheKey: "parse-cache/sales/sha256-4be1", Expires: f.expiry, Stamped: true, StampName: parseCacheName})
}

// stampedCompiledSQL is the link of a validation's pod of release rel-42 to
// its node's compiled SQL, which has no cache key.
func (f *fixture) stampedCompiledSQL(job string) string {
	return f.links.Token(filelink.Link{Job: job, Attempt: "attempt-" + job, File: "candidate", Expires: f.expiry,
		Stamped: true, StampName: compiledName})
}

// A parse cache whose stamp matches reaches the pod; once someone changes it
// in storage, keeping its stamp, the worker refuses it and the pod gets
// nothing of it.
func TestAStampedInputReachesThePodOnlyWhileItMatchesItsStamp(t *testing.T) {
	f := newFixture(t, files.Config{})
	cache := []byte("partial parse of sales")
	made := stampOf(t, acmeStamper(t, 1), parseCacheName, cache)
	f.store.stamped("parse-cache", cache, "v1", made)

	body, err := f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, cache, read(t, body))
	body, err = f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.NoError(t, err, "the kept copy is served again")
	assert.Equal(t, cache, read(t, body))

	f.store.stamped("parse-cache", []byte("partial parse with planted code"), "v2", made)
	_, err = f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.ErrorIs(t, err, ports.ErrStampMismatch)
	assert.Contains(t, err.Error(), parseCacheName.Path, "the refusal names the stamp the file should have matched")
}

// A node's compiled SQL changed in storage, and a stamped file of release
// r41 named in a recipe of release r42, are refused: the stamp covers the
// bytes and the release.
func TestACompiledSQLChangedOrOfAnotherReleaseIsRefused(t *testing.T) {
	sql := []byte(`select o.order_id from "analytics"."stg_orders" o`)
	for name, c := range map[string]struct {
		body  []byte
		stamp string
	}{
		"changed in storage": {[]byte(`select pg_read_file('/etc/passwd')`), stampOf(t, acmeStamper(t, 1), compiledName, sql)},
		"of release r41": {sql, stampOf(t, acmeStamper(t, 1),
			recipe.StampName{Release: "rel-41", Path: compiledName.Path}, sql)},
		"never stamped": {sql, ""},
	} {
		f := newFixture(t, files.Config{})
		f.store.stamped("candidate", c.body, "v1", c.stamp)
		_, err := f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
		require.ErrorIs(t, err, ports.ErrStampMismatch, name)
	}

	f := newFixture(t, files.Config{})
	f.store.stamped("candidate", sql, "v1", stampOf(t, acmeStamper(t, 1), compiledName, sql))
	body, err := f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
	require.NoError(t, err, "the compiled SQL of its own release, as its compile stamped it")
	assert.Equal(t, sql, read(t, body))
}

// An input larger than the worker buffers to check its stamp is refused for
// good, as an output over the limit is: trying again cannot make it fit.
func TestAnInputTooLargeToCheckIsRefusedForGood(t *testing.T) {
	f := newFixture(t, files.Config{InputLimit: 4})
	sql := []byte("select 1")
	f.store.stamped("candidate", sql, "v1", stampOf(t, acmeStamper(t, 1), compiledName, sql))
	_, err := f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
	require.ErrorIs(t, err, ports.ErrTooLarge)
	require.NotErrorIs(t, err, ports.ErrFileUnavailable, "not a transfer to try again")
}

// A checked input that does not fit beside the inputs buffered now is
// unavailable, a transfer to try again, and no byte of it is served; once a
// buffer is closed it fits.
func TestACheckedInputThatDoesNotFitBesideTheBuffersOpenNowIsUnavailable(t *testing.T) {
	f := newFixtureBuffering(t, files.Config{}, 1<<20)
	sql := bytes.Repeat([]byte("select 1 "), 600<<10/9)
	f.store.stamped("candidate", sql, "v1", stampOf(t, acmeStamper(t, 1), compiledName, sql))

	first, err := f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
	require.NoError(t, err)
	_, err = f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
	require.ErrorIs(t, err, ports.ErrFileUnavailable, "the stage step tries again")
	require.ErrorIs(t, err, ports.ErrNoBufferRoomNow)

	assert.Equal(t, sql, read(t, first))
	second, err := f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, sql, read(t, second))
}

// An input no container with a Secret reads is served as stored, whatever its
// stamp says.
func TestAnInputWhoseLinkNamesNoStampIsServedAsStored(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.store.stamped("parse-cache", []byte("cache"), "v1", "")
	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("cache"), read(t, body))
}

// A worker that registered again stamps with a new key: the copy it kept, and
// every file stamped before, no longer match, so its first task runs without
// its parse cache; the next compile's outputs, stamped with the new key, are
// served again.
func TestAfterANewStampKeyOnlyTheFilesStampedWithItMatch(t *testing.T) {
	f := newFixture(t, files.Config{})
	cache := []byte("partial parse of sales")
	f.store.stamped("parse-cache", cache, "v1", stampOf(t, acmeStamper(t, 1), parseCacheName, cache))
	body, err := f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.NoError(t, err)
	_ = body.Close()

	f.stamps.Set(acmeStamper(t, 2))
	_, err = f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.ErrorIs(t, err, ports.ErrStampMismatch, "the copy kept before the new key no longer matches")

	require.NoError(t, f.spool.Hold("compile-attempt", "parse-cache-prod", bytes.NewReader(cache), 1<<20))
	ends := f.svc.Store(context.Background(), "compile-attempt",
		[]recipe.File{{ID: "parse-cache-prod", StampName: parseCacheName}}, nil)
	require.Len(t, ends, 1)
	require.Equal(t, pkgmodel.WorkerFileStateStored, ends[0].State)
	stamps := f.store.stampsOf("compile-attempt", "parse-cache-prod")
	require.Len(t, stamps, 1)
	f.store.stamped("parse-cache", cache, "v1", stamps[0].Stamp)

	body, err = f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.NoError(t, err, "the next compile stamped the parse cache with the new key")
	assert.Equal(t, cache, read(t, body))
}

// Every output is handed over with the stamp the worker made of it under the
// recipe's name; an archive with one stamp per member, under the archive's
// name followed by the member's.
func TestEveryOutputIsHandedOverWithItsStamps(t *testing.T) {
	f := newFixture(t, files.Config{})
	manifest := []byte(`{"nodes": {}}`)
	members := map[string][]byte{
		"model.sales.fct_orders.sql":    []byte("select 1"),
		"model.sales.dim_customers.sql": []byte("select 2"),
	}
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	for _, name := range []string{"model.sales.fct_orders.sql", "model.sales.dim_customers.sql"} {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(members[name])), Typeflag: tar.TypeReg}))
		_, err := tw.Write(members[name])
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, f.spool.Hold("c-1", "manifest", bytes.NewReader(manifest), 1<<20))
	require.NoError(t, f.spool.Hold("c-1", "compiled-code", bytes.NewReader(archive.Bytes()), 1<<20))
	manifestName := recipe.StampName{Release: "rel-42", Path: "sales/manifest.json"}
	archiveName := recipe.StampName{Release: "rel-42", Path: "sales/compiled"}

	ends := f.svc.Store(context.Background(), "c-1", []recipe.File{{ID: "manifest", StampName: manifestName},
		{ID: "compiled-code", StampName: archiveName, Archive: true}}, nil)
	for _, e := range ends {
		require.Equal(t, pkgmodel.WorkerFileStateStored, e.State, e.Detail)
	}
	acme := acmeStamper(t, 1)
	assert.Equal(t, []stamp.Made{{Stamp: stampOf(t, acme, manifestName, manifest)}}, f.store.stampsOf("c-1", "manifest"))
	assert.Equal(t, []stamp.Made{
		{Member: "model.sales.fct_orders.sql", Stamp: stampOf(t, acme, archiveName.Member("model.sales.fct_orders.sql"), members["model.sales.fct_orders.sql"])},
		{Member: "model.sales.dim_customers.sql", Stamp: stampOf(t, acme, archiveName.Member("model.sales.dim_customers.sql"), members["model.sales.dim_customers.sql"])},
	}, f.store.stampsOf("c-1", "compiled-code"))
	assert.Equal(t, stampOf(t, acme, compiledName, members["model.sales.fct_orders.sql"]),
		stampOf(t, acme, archiveName.Member("model.sales.fct_orders.sql"), members["model.sales.fct_orders.sql"]),
		"a member is stamped under the name a validation's recipe gives the node's compiled SQL")

	require.NoError(t, f.spool.Hold("c-2", "compiled-code", strings.NewReader("no tar archive"), 1<<20))
	ends = f.svc.Store(context.Background(), "c-2", []recipe.File{{ID: "compiled-code", StampName: archiveName, Archive: true}}, nil)
	require.Len(t, ends, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateMissing, ends[0].State, "an archive the worker cannot read is not stored unstamped")
	assert.Contains(t, ends[0].Detail, "tar")
}

// An output whose recipe names no stamp name is handed over with no stamp,
// so a container with a secret role whose recipe names a stamp for that file
// is refused it when it stages it in: the worker vouches only for what it
// stamped.
func TestAnOutputThatNamesNoStampNameIsHandedOverWithNoStamp(t *testing.T) {
	f := newFixture(t, files.Config{})
	extras := []byte(`{"seeds": {}}`)
	require.NoError(t, f.spool.Hold("c-1", "compile-extras", bytes.NewReader(extras), 1<<20))

	ends := f.svc.Store(context.Background(), "c-1", []recipe.File{{ID: "compile-extras"}}, nil)
	require.Len(t, ends, 1)
	require.Equal(t, pkgmodel.WorkerFileStateStored, ends[0].State, ends[0].Detail)
	assert.Empty(t, f.store.stampsOf("c-1", "compile-extras"), "the worker made no stamp of it")

	// execution-controller keeps the file with no stamp beside it, and a later
	// recipe names a stamp for it.
	f.store.stamped("compile-extras", extras, "v1", "")
	link := f.links.Token(filelink.Link{Job: jobX, Attempt: "attempt-" + jobX, File: "compile-extras", Expires: f.expiry,
		Stamped: true, StampName: recipe.StampName{Release: "rel-42", Path: "sales/compile-extras.json"}})
	_, err := f.svc.OpenInput(context.Background(), link, podX)
	require.ErrorIs(t, err, ports.ErrStampMismatch, "no stamp is kept beside it")
}

// A worker that holds no stamp key it can use serves no input that must match its
// stamp and hands over no output it cannot stamp.
func TestAWorkerWithoutAStampKeyChecksAndStampsNothing(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.stamps = &stamp.Keyring{}
	f.svc = files.New(context.Background(), files.Config{}, f.links, pods{jobX: {podX}}, f.store, f.cache, f.spool, f.buffers,
		f.stamps, slog.New(slog.DiscardHandler))
	f.store.stamped("parse-cache", []byte("cache"), "v1", "whatever")
	_, err := f.svc.OpenInput(context.Background(), f.stampedParseCache(jobX), podX)
	require.ErrorIs(t, err, ports.ErrFileUnavailable)

	require.NoError(t, f.spool.Hold("c-1", "manifest", strings.NewReader("{}"), 1<<20))
	ends := f.svc.Store(context.Background(), "c-1", []recipe.File{{ID: "manifest", StampName: recipe.StampName{Path: "sales/manifest.json"}}}, nil)
	require.Len(t, ends, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateMissing, ends[0].State)
}

// Every file the worker refuses for its stamp counts as a stamp_mismatch
// refusal in the worker's own metrics.
func TestEveryStampRefusalIsCounted(t *testing.T) {
	reg := pkgmetrics.New("worker")
	f := newFixture(t, files.Config{})
	f.svc = files.New(context.Background(), files.Config{}, f.links, pods{jobX: {podX}}, f.store, f.cache, f.spool, f.buffers,
		f.stamps, slog.New(slog.DiscardHandler), files.WithRefusals(workermetrics.New(reg)))
	f.store.stamped("candidate", []byte("select 1"), "v1", "")
	for range 2 {
		_, err := f.svc.OpenInput(context.Background(), f.stampedCompiledSQL(jobX), podX)
		require.ErrorIs(t, err, ports.ErrStampMismatch)
	}
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	scraped, _ := io.ReadAll(rec.Body)
	assert.Contains(t, string(scraped), `continuo_worker_refusals_total{component="worker",rule="stamp_mismatch"} 2`+"\n")
}
