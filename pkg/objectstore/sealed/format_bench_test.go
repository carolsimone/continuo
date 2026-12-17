package sealed_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// The benchmarks of this file time the format alone, sealing and opening a
// file of the size of the manifest the worker port's delivery benchmark
// stores, so a change to the format shows as time per byte apart from the
// port and the store. Run from pkg:
//
//	go test -run '^$' -bench 'BenchmarkSeal|BenchmarkOpen' -benchmem -count 10 ./objectstore/sealed/

// benchFileBytes is the plaintext size of the benchmarks' file.
const benchFileBytes = 8 << 20

const benchKey = "tenants/acme/projects/sales/r42/manifest.json"

// BenchmarkSeal_AManifest times sealing an 8 MiB file written in chunks of
// 1 MiB, as the worker port writes a delivered file.
func BenchmarkSeal_AManifest(b *testing.B) {
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	if err != nil {
		b.Fatal(err)
	}
	chunk := bytes.Repeat([]byte("m"), 1<<20)
	b.SetBytes(benchFileBytes)
	b.ResetTimer()
	for range b.N {
		w, err := keys.NewWriter(io.Discard, benchKey)
		if err != nil {
			b.Fatal(err)
		}
		for written := 0; written < benchFileBytes; written += len(chunk) {
			if _, err := w.Write(chunk); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkOpen_AManifest times opening a sealed 8 MiB file.
func BenchmarkOpen_AManifest(b *testing.B) {
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	if err != nil {
		b.Fatal(err)
	}
	var object bytes.Buffer
	w, err := keys.NewWriter(&object, benchKey)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := w.Write(bytes.Repeat([]byte("m"), benchFileBytes)); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(benchFileBytes)
	b.ResetTimer()
	for range b.N {
		r, err := keys.NewReader(bytes.NewReader(object.Bytes()), benchKey)
		if err != nil {
			b.Fatal(err)
		}
		n, err := io.Copy(io.Discard, r)
		if err != nil || n != benchFileBytes {
			b.Fatalf("opened %d bytes: %v", n, err)
		}
	}
}
