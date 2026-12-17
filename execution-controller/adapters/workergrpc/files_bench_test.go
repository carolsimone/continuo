//go:build integration

package workergrpc_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// The benchmarks of this file time the worker port's file and live output
// paths as a worker uses them: real gRPC over mutual TLS, the attempt and its
// Run intent in the real execution database, the files sealed in a memory
// store, as execution-controller stores a tenant's files, and the live output
// in the Redis of make test-go. Each moves the bytes of one
// file or one container's output per iteration, so a change to the path
// shows as time per byte.
//
// Each runs with every tenant held to a quota, as execution-controller runs,
// at the largest rates the settings accept (benchQuota), so it times what
// holding a tenant to its quota costs, not the quota's own cap.
//
// Run from execution-controller, with `make test-deps-up` running and the
// database and Redis settings `make test-go` passes:
//
//	POSTGRES_HOST=localhost POSTGRES_PORT=$PG_HOST_PORT POSTGRES_DB=continuo_execution \
//	  POSTGRES_USER=continuo_svc POSTGRES_PASSWORD=continuo DB_SSLMODE=disable \
//	  REDIS_ADDR=localhost:$REDIS_HOST_PORT \
//	  go test -tags integration -run '^$' -bench 'BenchmarkFetch_|BenchmarkDeliver_|BenchmarkOutput_' -benchmem -count 10 ./adapters/workergrpc/

// benchQuota is the quota every tenant of the benchmarks gets: the largest
// the settings accept.
var benchQuota = withQuotas(model.TenantQuota{FileStreams: 1<<31 - 1, FileBytesPerSecond: 1<<31 - 1, OutputBytesPerSecond: 1<<31 - 1}, nil)

// startSealedBenchFiles serves the worker port with every tenant held to
// benchQuota and the files sealed in a memory store, as execution-controller
// keeps them, and returns the sealed store.
func startSealedBenchFiles(b *testing.B) (*harness, *sealed.Store) {
	b.Helper()
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	if err != nil {
		b.Fatal(err)
	}
	var store *sealed.Store
	h, _, _ := startFilesWith(b, func(_ ports.FileStore, mem *objectstoretest.Memory) ports.FileStore {
		store = sealed.NewStore(mem, keys)
		return s3adapter.NewFileStore(store)
	}, benchQuota)
	return h, store
}

// parseCacheBytes is the size of the parse cache the fetch benchmark serves:
// the large parse cache of the worker baseline's W4 workload.
const parseCacheBytes = 48 << 20

// BenchmarkFetch_AParseCache times a worker's Fetch of a 48 MiB parse cache.
func BenchmarkFetch_AParseCache(b *testing.B) {
	h, store := startSealedBenchFiles(b)
	cert := h.register(b, "worker")
	d := assignWithFiles(b, h.db)
	ref, err := objectstore.ParseRef(parseCacheAt)
	if err != nil {
		b.Fatal(err)
	}
	if err := store.Put(context.Background(), ref, bytes.Repeat([]byte("p"), parseCacheBytes), "application/octet-stream"); err != nil {
		b.Fatal(err)
	}
	client := h.dial(b, cert)
	b.SetBytes(parseCacheBytes)
	b.ResetTimer()
	for range b.N {
		header, data := fetch(b, client, d.ID().String(), "parse-cache", "")
		if header.GetRefused() != "" || len(data) != parseCacheBytes {
			b.Fatalf("fetched %d bytes, refused %q", len(data), header.GetRefused())
		}
	}
}

// manifestBytes is the size of the manifest the delivery benchmark stores:
// the manifest of the worker baseline's large project.
const manifestBytes = 8 << 20

// BenchmarkDeliver_AManifest times a worker's Deliver of an 8 MiB manifest,
// an output its Run's recipe names, in chunks of
// workerprotocol.FileChunkBytes.
func BenchmarkDeliver_AManifest(b *testing.B) {
	h, _ := startSealedBenchFiles(b)
	cert := h.register(b, "worker")
	d := assignWithFiles(b, h.db)
	client := h.dial(b, cert)
	chunk := bytes.Repeat([]byte("m"), workerprotocol.FileChunkBytes)
	b.SetBytes(manifestBytes)
	b.ResetTimer()
	for range b.N {
		up, err := client.Deliver(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		first := &workerv1.FileChunk{Attempt: d.ID().String(), Kind: workerprotocol.FileKindOutput, File: "manifest",
			Stamps: []*workerv1.FileStamp{{Stamp: fakeStamp("manifest")}}, Data: chunk}
		if err := up.Send(first); err != nil {
			b.Fatal(err)
		}
		for sent := len(chunk); sent < manifestBytes; sent += len(chunk) {
			if err := up.Send(&workerv1.FileChunk{Data: chunk}); err != nil {
				b.Fatal(err)
			}
		}
		stored, err := up.CloseAndRecv()
		if err != nil || stored.GetRefused() != "" {
			b.Fatalf("delivery refused %q: %v", stored.GetRefused(), err)
		}
	}
}

// outputBytes is how much one container prints in the output benchmark: one
// container of the worker baseline's W3 workload.
const outputBytes = 10 << 20

// BenchmarkOutput_AContainersTenMegabytes times a worker's Output call that
// sends 10 MiB of one container's output, in chunks of
// workerprotocol.OutputChunkBytes, into the live buffer.
func BenchmarkOutput_AContainersTenMegabytes(b *testing.B) {
	h, _ := startOutput(b, benchQuota)
	cert := h.register(b, "worker")
	d := assignToWorker(b, h.db)
	client := h.dial(b, cert)
	chunk := bytes.Repeat([]byte("o"), workerprotocol.OutputChunkBytes)
	b.SetBytes(outputBytes)
	b.ResetTimer()
	for i := range b.N {
		call, err := client.Output(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		// A container of its own each time, so every call starts at offset 0.
		if err := call.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: fmt.Sprintf("dbt-job-%d", i),
			StartedAt: timestamppb.Now()}); err != nil {
			b.Fatal(err)
		}
		if answer, err := call.Recv(); err != nil || answer.GetRefused() != "" {
			b.Fatalf("output refused %q: %v", answer.GetRefused(), err)
		}
		for offset := 0; offset < outputBytes; offset += len(chunk) {
			if err := call.Send(&workerv1.OutputChunk{Offset: uint64(offset), Data: chunk}); err != nil { //nolint:gosec // G115: offsets stay far below 2^63.
				b.Fatal(err)
			}
		}
		if err := call.CloseSend(); err != nil {
			b.Fatal(err)
		}
		for {
			if _, err := call.Recv(); err != nil {
				break
			}
		}
	}
}
