//go:build integration

package workerreports_test

import (
	"context"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// BenchmarkExit_ARefusedRunsRecord and BenchmarkExit_AnEndedAttemptsRecord
// time Service.Exit storing one exit record of an attempt handed to the
// worker, in one transaction against the real execution-controller Postgres:
// the record of a Run the worker refused, and the record of an attempt whose
// container ended, with the node telemetry of a node that sent 20 queries. Each
// iteration hands a new attempt outside the timer.
//
// Run from execution-controller, with `make test-deps-up` running and the
// database settings `make test-go` passes:
//
//	POSTGRES_HOST=localhost POSTGRES_PORT=$PG_HOST_PORT POSTGRES_DB=continuo_execution \
//	  POSTGRES_USER=continuo_svc POSTGRES_PASSWORD=continuo DB_SSLMODE=disable \
//	  go test -tags integration -run '^$' -bench 'BenchmarkExit_' -benchmem -count 10 ./service/workerreports/
func BenchmarkExit_ARefusedRunsRecord(b *testing.B) {
	benchExit(b, func() model.ExitRecord {
		return model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalRecipeUnsupported,
			PlatformText: "recipe version 9, not 1", Digest: "sha256:" + uuid.NewString()}
	})
}

func BenchmarkExit_AnEndedAttemptsRecord(b *testing.B) {
	told := numbers()
	told.Queries = slices.Repeat(told.Queries, 20)
	benchExit(b, func() model.ExitRecord {
		rec := ended(0, "Completed successfully")
		rec.NodeTelemetry = told
		return rec
	})
}

func benchExit(b *testing.B, record func() model.ExitRecord) {
	f := newFixture(b)
	ctx := context.Background()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		d := f.handed(b)
		rec := record()
		b.StartTimer()
		if err := f.svc.Exit(ctx, acme, d.ID(), rec); err != nil {
			b.Fatal(err)
		}
	}
}
