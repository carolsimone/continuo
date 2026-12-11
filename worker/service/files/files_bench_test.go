package files_test

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/diskfiles"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/files"
)

// The benchmarks of the worker's file service time the paths every Job's
// files take through the worker, on the worker's real disk (diskfiles), with
// execution-controller in memory: serving a dbt task's parse cache from the
// copy the worker keeps, serving a validation's compiled SQL, which has no
// cache key, and storing a compile's outputs, each with the stamps a Job of
// the worker's cluster reads and writes them with. The sizes are those of the
// worker benchmark's big project (W4): a 48 MiB parse cache, a manifest of 8
// MiB and a compiled code archive of 500 nodes.
//
// Run them with:
//
//	cd worker && go test ./service/files/ -run '^$' -bench . -count 10 -benchmem

const (
	benchParseCacheBytes = 48 << 20
	benchManifestBytes   = 8 << 20
	benchNodes           = 500
	benchNodeBytes       = 4 << 10
)

// benchService is the file service over the real disk cache, spool and
// buffers in a folder of b's, stamping with the key of byte 1 for tenant
// acme.
func benchService(b *testing.B) (*files.Service, filelink.Signer, *store, *diskfiles.Spool) {
	b.Helper()
	key, err := filelink.NewKey()
	if err != nil {
		b.Fatal(err)
	}
	links, err := filelink.NewSigner(key)
	if err != nil {
		b.Fatal(err)
	}
	dir := b.TempDir()
	cache, err := diskfiles.NewCache(dir+"/cache", 1<<30)
	if err != nil {
		b.Fatal(err)
	}
	spool, err := diskfiles.NewSpool(dir + "/outputs")
	if err != nil {
		b.Fatal(err)
	}
	buffers, err := diskfiles.NewBuffers(dir + "/buffers")
	if err != nil {
		b.Fatal(err)
	}
	ring := &stamp.Keyring{}
	ring.Set(benchStamper(b))
	st := newStore()
	svc := files.New(context.Background(), files.Config{}, links, pods{jobX: {podX}}, st, cache, spool, buffers, ring,
		slog.New(slog.DiscardHandler))
	return svc, links, st, spool
}

// benchStamper is the stamper benchService stamps with.
func benchStamper(b *testing.B) stamp.Stamper {
	b.Helper()
	s, err := stamp.NewStamper(bytes.Repeat([]byte{1}, stamp.KeyBytes), "acme")
	if err != nil {
		b.Fatal(err)
	}
	return s
}

// stored keeps body as the input file of st, at version v1, with the stamp
// of name beside it.
func stored(b *testing.B, st *store, file string, name recipe.StampName, body []byte) {
	b.Helper()
	made, err := benchStamper(b).Make(name, bytes.NewReader(body))
	if err != nil {
		b.Fatal(err)
	}
	st.stamped(file, body, "v1", made)
}

// drain reads an input the service serves to its end, as the stage-in step
// does.
func drain(b *testing.B, svc *files.Service, token string) {
	b.Helper()
	body, err := svc.OpenInput(context.Background(), token, podX)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, body); err != nil {
		b.Fatal(err)
	}
	_ = body.Close()
}

// BenchmarkServeTheKeptParseCache times one dbt task pod reading the parse
// cache of its image from the copy the worker keeps, once execution-controller
// answered that the stored file is unchanged.
func BenchmarkServeTheKeptParseCache(b *testing.B) {
	svc, links, st, _ := benchService(b)
	name := recipe.StampName{Path: "sales/parse-cache/sha256-4be1/partial_parse.msgpack"}
	stored(b, st, "parse-cache", name, bytes.Repeat([]byte("p"), benchParseCacheBytes))
	token := links.Token(filelink.Link{Job: jobX, Attempt: "attempt-x", File: "parse-cache",
		CacheKey: "parse-cache/sales/sha256-4be1", Expires: time.Now().Add(time.Hour), Stamped: true, StampName: name})
	drain(b, svc, token)
	b.SetBytes(benchParseCacheBytes)
	b.ResetTimer()
	for b.Loop() {
		drain(b, svc, token)
	}
}

// BenchmarkServeACompiledSQL times one validation pod reading its node's
// compiled SQL, which has no cache key.
func BenchmarkServeACompiledSQL(b *testing.B) {
	svc, links, st, _ := benchService(b)
	name := recipe.StampName{Release: "rel-42", Path: "sales/compiled/model.sales.fct_orders.sql"}
	stored(b, st, "candidate", name, bytes.Repeat([]byte("s"), benchNodeBytes))
	token := links.Token(filelink.Link{Job: jobX, Attempt: "attempt-x", File: "candidate", Expires: time.Now().Add(time.Hour),
		Stamped: true, StampName: name})
	b.SetBytes(benchNodeBytes)
	b.ResetTimer()
	for b.Loop() {
		drain(b, svc, token)
	}
}

// BenchmarkStoreTheOutputsOfACompile times the worker handing a compile's
// five outputs, held on its disk, to execution-controller.
func BenchmarkStoreTheOutputsOfACompile(b *testing.B) {
	svc, _, _, spool := benchService(b)
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	for i := range benchNodes {
		node := bytes.Repeat([]byte("c"), benchNodeBytes)
		if err := tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("model.sales.node_%d.sql", i), Mode: 0o644,
			Size: int64(len(node)), Typeflag: tar.TypeReg}); err != nil {
			b.Fatal(err)
		}
		if _, err := tw.Write(node); err != nil {
			b.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		b.Fatal(err)
	}
	held := map[string][]byte{
		"manifest":              bytes.Repeat([]byte("m"), benchManifestBytes),
		"compiled-code":         archive.Bytes(),
		"compile-extras":        bytes.Repeat([]byte("e"), 64<<10),
		"parse-cache-prod":      bytes.Repeat([]byte("p"), benchParseCacheBytes),
		"parse-cache-candidate": bytes.Repeat([]byte("q"), benchParseCacheBytes),
	}
	outputs := []recipe.File{
		{ID: "manifest", StampName: recipe.StampName{Release: "rel-42", Path: "sales/manifest.json"}},
		{ID: "compiled-code", Archive: true, StampName: recipe.StampName{Release: "rel-42", Path: "sales/compiled"}},
		{ID: "compile-extras", StampName: recipe.StampName{Release: "rel-42", Path: "sales/compile-extras.json"}},
		{ID: "parse-cache-prod", StampName: recipe.StampName{Path: "sales/parse-cache/sha256-4be1/partial_parse.msgpack"}},
		{ID: "parse-cache-candidate", StampName: recipe.StampName{Release: "rel-42", Path: "sales/partial_parse.candidate.msgpack"}},
	}
	var total int64
	for _, out := range outputs {
		if err := spool.Hold("attempt-x", out.ID, bytes.NewReader(held[out.ID]), 1<<30); err != nil {
			b.Fatal(err)
		}
		total += int64(len(held[out.ID]))
	}
	b.SetBytes(total)
	b.ResetTimer()
	for b.Loop() {
		for _, end := range svc.Store(context.Background(), "attempt-x", outputs, nil) {
			if end.Location == "" {
				b.Fatalf("output %s was not stored: %s", end.File, end.Detail)
			}
		}
	}
}
