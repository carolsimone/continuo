//go:build integration

package workerreports_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/google/uuid"
)

// BenchmarkProgress_OneAttempt times Service.Progress storing every progress
// message the worker sends of one attempt that starts as usual (progressOf),
// in the order it sends them, each in a transaction of its own against the
// real execution-controller Postgres. It reports how many attempt reports the
// messages of one attempt write to the outbox (reports/op). Each iteration
// hands a new attempt outside the timer.
//
// Run from execution-controller, with `make test-deps-up` running and the
// database settings `make test-go` passes:
//
//	POSTGRES_HOST=localhost POSTGRES_PORT=$PG_HOST_PORT POSTGRES_DB=continuo_execution \
//	  POSTGRES_USER=continuo_svc POSTGRES_PASSWORD=continuo DB_SSLMODE=disable \
//	  go test -tags integration -run '^$' -bench 'BenchmarkProgress_' -benchmem -count 10 ./service/workerreports/
func BenchmarkProgress_OneAttempt(b *testing.B) {
	f := newFixture(b)
	ctx := context.Background()
	reports := func() (n int) {
		if err := f.db.Get(&n, `SELECT count(*) FROM execution_outbox WHERE event_type = $1`, event.EventTypeTaskStatusReport); err != nil {
			b.Fatal(err)
		}
		return n
	}
	before := reports()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		messages := progressOf(f.handed(b).ID(), uint64(i+1))
		b.StartTimer()
		for _, p := range messages {
			if err := f.svc.Progress(ctx, acme, p); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(reports()-before)/float64(b.N), "reports/op")
}

// progressOf is every progress message the worker sends of the attempt of the
// Run intent, in order: it created the Job, the pod got its machine, the main
// container started, and the node's code started. Each tells again what the ones
// before it told.
func progressOf(attempt uuid.UUID, intent uint64) []workerconn.Progress {
	created := workerconn.Progress{Attempt: attempt, AcceptedIntent: intent, Telemetry: workerconn.Telemetry{JobCreatedAt: &jobCreated}}
	placed := created
	placed.Telemetry = allSeen
	running := placed
	running.Running = &workerconn.ContainerRunning{Container: "dbt-job", Main: true, Since: mainBegan}
	coding := running
	coding.Telemetry.MainContainerStartedAt, coding.Telemetry.CodeStartedAt = &mainBegan, &codeBegan
	created.DoneUpTo = intent
	return []workerconn.Progress{created, placed, running, coding}
}
