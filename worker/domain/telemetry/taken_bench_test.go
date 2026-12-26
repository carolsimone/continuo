package telemetry_test

import (
	"fmt"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/telemetry"
)

// BenchmarkLive measures the live numbers of an attempt with 20 queries, about as
// many as a short dbt node sends in all, and with 300, the most the worker keeps. The
// worker works them out after each send of a pod, so once a second for each running
// attempt, and holds back its other attempts meanwhile.
//
// Run it with:
//
//	go test ./domain/telemetry/ -run '^$' -bench Live -benchmem -count 10
func BenchmarkLive(b *testing.B) {
	for _, held := range []int{20, telemetry.MaxQueries} {
		b.Run(fmt.Sprintf("queries=%d", held), func(b *testing.B) {
			var taken telemetry.Taken
			for i := 1; i <= held; i++ {
				taken.Take("pod-1", traces(after(float64(i)), float64(i), query(int64(i), float64(i), float64(i)+0.1*float64(i%7))))
			}
			b.ReportAllocs()
			for b.Loop() {
				if live := taken.Live(); len(live.SoFar.Queries) != held {
					b.Fatalf("%d queries are listed", len(live.SoFar.Queries))
				}
			}
		})
	}
}
