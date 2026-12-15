package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// BenchmarkCompiledCodeArchive times the archive step of a compile on a
// manifest of 1,000 and of 10,000 nodes (90% SQL models, 5% Python models, 5%
// seeds): reading the manifest and writing the archive. COMPILED_CODE_BENCH_DIR
// may name a folder that holds manifest-1000.json and manifest-10000.json to
// time instead.
//
//	cd execution-controller && go test ./cmd/continuo-dbt -run '^$' -bench BenchmarkCompiledCodeArchive -count 10 -benchmem
func BenchmarkCompiledCodeArchive(b *testing.B) {
	quiet := logger
	logger = slog.New(slog.DiscardHandler)
	b.Cleanup(func() { logger = quiet })
	dir := os.Getenv("COMPILED_CODE_BENCH_DIR")
	for _, n := range []int{1000, 10000} {
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			manifest := filepath.Join(dir, fmt.Sprintf("manifest-%d.json", n))
			if dir == "" {
				manifest = benchManifest(b, n)
			}
			archive := filepath.Join(b.TempDir(), "compiled-code.tar")
			b.ResetTimer()
			for b.Loop() {
				if err := writeCompiledCode(manifest, archive); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// benchManifest writes a manifest of n nodes and returns its path.
func benchManifest(b *testing.B, n int) string {
	b.Helper()
	nodes := make(map[string]any, n)
	for i := range n {
		switch i % 20 {
		case 0:
			nodes[fmt.Sprintf("seed.bench.seed_%d", i)] = map[string]any{"resource_type": "seed"}
		case 1:
			nodes[fmt.Sprintf("model.bench.py_%d", i)] = map[string]any{"resource_type": "model", "language": "python",
				"compiled_code": fmt.Sprintf("def model(dbt, session):\n    return session.table('t%d')\n", i)}
		default:
			sql := fmt.Sprintf("select o.order_id, o.amount, c.name\nfrom \"analytics\".\"stg_orders_%d\" o\n"+
				"join \"analytics\".\"customers\" c on c.id = o.customer_id\nwhere o.amount > 0\n", i)
			nodes[fmt.Sprintf("model.bench.m_%d", i)] = map[string]any{"resource_type": "model", "language": "sql",
				"compiled_code": strings.Repeat(sql, 8)}
		}
	}
	raw, err := json.Marshal(map[string]any{"nodes": nodes})
	if err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(b.TempDir(), "manifest.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		b.Fatal(err)
	}
	return path
}
