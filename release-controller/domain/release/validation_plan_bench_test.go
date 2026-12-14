package release_test

import (
	"fmt"
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// BenchmarkPlanValidation measures planning the nodes a release check builds
// for a release that changes one node, on a topology of chains of 84 nodes
// where every tenth node of a chain also reads the node at its place in the
// chain before: 713 nodes (the size of dev's topology) and ten times that.
//
//	go test -run '^$' -bench PlanValidation -count 10 -benchmem ./domain/release/
func BenchmarkPlanValidation(b *testing.B) {
	for _, n := range []int{713, 7130} {
		topo := benchChains(n)
		changed := []string{benchNodeID(n/2 - (n/2)%84 + 1)}
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = release.PlanValidation(topo, changed, nil, nil)
			}
		})
	}
}

func benchNodeID(i int) string { return fmt.Sprintf("p%d.n%d", i/84, i) }

func benchChains(n int) release.Topology {
	topo := make(release.Topology, 0, n)
	for i := range n {
		var ups []string
		if i%84 != 0 {
			ups = append(ups, benchNodeID(i-1))
		}
		if i%10 == 0 && i >= 84 {
			ups = append(ups, benchNodeID(i-84))
		}
		topo = append(topo, release.Node{UniqueID: benchNodeID(i), NodeType: "dbt-model", ProjectName: fmt.Sprintf("p%d", i/84), UpstreamUniqueIDs: ups})
	}
	return topo
}

// BenchmarkTablesToCheck measures listing the tables a release check asks
// production about, for a release that changes one node in the middle of the
// chains of BenchmarkPlanValidation: 713 nodes (the size of dev's topology)
// and ten times that.
//
//	go test -run '^$' -bench TablesToCheck -count 10 -benchmem ./domain/release/
func BenchmarkTablesToCheck(b *testing.B) {
	for _, n := range []int{713, 7130} {
		topo := benchChains(n)
		changed := []string{benchNodeID(n/2 - (n/2)%84 + 41)}
		plan := release.PlanValidation(topo, changed, nil, nil)
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = release.TablesToCheck(topo, plan)
			}
		})
	}
}
