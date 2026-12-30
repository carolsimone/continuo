package handlers_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/require"
)

// BenchmarkHandleParsedManifest_NothingToValidate times release-controller
// acting on the parse result of a release whose nodes all equal production's,
// from the event to the promotion, with the fakes of these tests: 713 nodes
// (the size of dev's topology) and ten times that, a tenth of them the
// releasing project's. Every check that runs right after the parse runs, and
// no plan of a validation hides its cost.
//
// Run from release-controller:
//
//	go test -run '^$' -bench HandleParsedManifest -benchtime 30x -count 10 -benchmem ./service/handlers/
func BenchmarkHandleParsedManifest_NothingToValidate(b *testing.B) {
	for _, n := range []int{713, 7130} {
		topo := make(release.Topology, 0, n)
		for i := range n {
			table := fmt.Sprintf("n%d", i)
			topo = append(topo, release.Node{UniqueID: "analytics." + table, SchemaName: "analytics", TableName: table,
				ResolvedRelationID: "analytics." + table, ProjectName: fmt.Sprintf("svc-%c", 'a'+rune(i%10)), NodeType: "dbt-model",
				ContentHash: fmt.Sprintf("sha256:%d", i)})
		}
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				deps, store := seedToParsing(b, "rA", map[string]string{"svc-a": "sha-a"})
				deps.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
				seedProd(b, deps, store, "r0", topo, time.Unix(50, 0).UTC())
				in := handlers.HandleParsedManifestInput{ReleaseID: "rA", Status: "ok", TopologyRef: putTopology(b, deps, "rA", topo)}
				b.StartTimer()
				if err := handlers.HandleParsedManifest(context.Background(), deps, in); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				r, err := store.GetRelease("rA")
				require.NoError(b, err)
				require.Equal(b, releasecheck.StatusPromoted, r.Status())
				b.StartTimer()
			}
		})
	}
}
