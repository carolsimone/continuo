//go:build integration

package db_test

import (
	"context"
	"testing"

	pkgdb "github.com/carolsimone/continuo/pkg/db"
)

// BenchmarkOpen measures what one new connection to Postgres costs: it opens a
// pool, which opens one connection and pings it, and closes the pool. A
// component pays it when a burst needs one more connection, and at most once per
// connection every 30 minutes.
//
// Run from pkg, with the POSTGRES_* settings `make test-go COMPONENT=pkg` sets:
//
//	go test -tags integration -run '^$' -bench 'BenchmarkOpen$' -benchmem -count 10 ./db/
func BenchmarkOpen(b *testing.B) {
	cfg := testPostgres(b)
	b.ReportAllocs()
	for b.Loop() {
		db, err := pkgdb.Open(context.Background(), cfg, startupTestPool)
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
