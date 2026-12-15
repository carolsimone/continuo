package release

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func failed(ids ...string) []FailedNode {
	nodes := make([]FailedNode, len(ids))
	for i, id := range ids {
		nodes[i] = FailedNode{NodeID: id, Project: "svc"}
	}
	return nodes
}

func skipped(ids ...string) []FailedNode {
	nodes := failed(ids...)
	for i := range nodes {
		nodes[i].Skipped = true
	}
	return nodes
}

func concat(groups ...[]FailedNode) []FailedNode {
	var all []FailedNode
	for _, g := range groups {
		all = append(all, g...)
	}
	return all
}

func numberedNodes(n int) []FailedNode {
	nodes := make([]FailedNode, n)
	for i := range nodes {
		nodes[i] = FailedNode{NodeID: fmt.Sprintf("n%d", i+1), Project: "svc"}
	}
	return nodes
}

func TestSummarizeValidationFailure_NamesTheFailedNodeAndItsProject(t *testing.T) {
	got := SummarizeValidationFailure(133,
		[]FailedNode{{NodeID: "analytics.daily_transactions", Project: "core"}}, nil)

	assert.Equal(t, "1 of 133 nodes failed validation: analytics.daily_transactions (core)", got)
}

func TestSummarizeValidationFailure_JoinsSeveralNodesWithAnd(t *testing.T) {
	got := SummarizeValidationFailure(10, []FailedNode{
		{NodeID: "a", Project: "core"},
		{NodeID: "b", Project: "finance"},
		{NodeID: "c", Project: "finance"},
	}, nil)

	assert.Equal(t, "3 of 10 nodes failed validation: a (core), b (finance) and c (finance)", got)
}

func TestSummarizeValidationFailure_OmitsTheProjectWhenTheTopologyDoesNotNameOne(t *testing.T) {
	got := SummarizeValidationFailure(4, []FailedNode{{NodeID: "lone_model"}}, nil)

	assert.Equal(t, "1 of 4 nodes failed validation: lone_model", got)
}

func TestSummarizeValidationFailure_NamesAtMostFiveNodesAndCountsTheRest(t *testing.T) {
	got := SummarizeValidationFailure(40, numberedNodes(12), nil)

	assert.Equal(t,
		"12 of 40 nodes failed validation: n1 (svc), n2 (svc), n3 (svc), n4 (svc), n5 (svc) and 7 more",
		got)
}

func TestSummarizeValidationFailure_ExactlyFiveNodesAreAllNamed(t *testing.T) {
	got := SummarizeValidationFailure(9, numberedNodes(5), nil)

	assert.Equal(t,
		"5 of 9 nodes failed validation: n1 (svc), n2 (svc), n3 (svc), n4 (svc) and n5 (svc)",
		got)
}

func TestSummarizeValidationFailure_CountsSkippedNodesApartFromFailedOnes(t *testing.T) {
	// A node skipped because its upstream failed is a consequence, not a failure:
	// it is counted, never listed, and not part of the "failed" figure.
	got := SummarizeValidationFailure(44, concat(failed("f1", "f2", "f3"), skipped("s1", "s2", "s3", "s4")), nil)

	assert.Equal(t,
		"3 of 44 nodes failed validation: f1 (svc), f2 (svc) and f3 (svc); 4 were skipped because an upstream failed",
		got)
}

func TestSummarizeValidationFailure_SingularForOneSkippedNode(t *testing.T) {
	got := SummarizeValidationFailure(10, concat(failed("f1"), skipped("s1")), nil)

	assert.Equal(t, "1 of 10 nodes failed validation: f1 (svc); 1 was skipped because an upstream failed", got)
}

func TestSummarizeValidationFailure_NamesFailedNodesAheadOfSkippedOnesWhateverTheInputOrder(t *testing.T) {
	// The caller hands the nodes in id order, so skipped nodes can sort ahead of
	// the ones that actually failed; the failures are what must be named.
	nodes := concat(skipped("a-skipped"), failed("b-failed"), skipped("c-skipped"), failed("d-failed"))

	got := SummarizeValidationFailure(10, nodes, nil)

	assert.Equal(t,
		"2 of 10 nodes failed validation: b-failed (svc) and d-failed (svc); 2 were skipped because an upstream failed",
		got)
}

func TestSummarizeValidationFailure_CapsTheNamedFailuresEvenWhenSkippedNodesFillTheFront(t *testing.T) {
	nodes := concat(skipped("s1", "s2", "s3", "s4", "s5", "s6"), numberedNodes(7))

	got := SummarizeValidationFailure(40, nodes, nil)

	assert.Equal(t,
		"7 of 40 nodes failed validation: n1 (svc), n2 (svc), n3 (svc), n4 (svc), n5 (svc) and 2 more; 6 were skipped because an upstream failed",
		got)
}

func TestSummarizeValidationFailure_SaysSoWhenOnlySkippedNodesWereRecorded(t *testing.T) {
	// The aggregate said failed and nodes were skipped, but the failing node's own
	// result is not in the store.
	assert.Equal(t,
		"validation failed, but no node reported a failure; 3 nodes were skipped because an upstream failed",
		SummarizeValidationFailure(7, skipped("s1", "s2", "s3"), nil))
	assert.Equal(t,
		"validation failed, but no node reported a failure; 1 node was skipped because an upstream failed",
		SummarizeValidationFailure(7, skipped("s1"), nil))
}

func TestSummarizeValidationFailure_NamesTheChangedUpstreamNearestFirst(t *testing.T) {
	got := SummarizeValidationFailure(10, failed("a"), []ChangedAncestor{
		{NodeID: "far", Project: "finance", Depth: 3},
		{NodeID: "near", Project: "core", Depth: 1},
	})

	assert.Equal(t,
		"1 of 10 nodes failed validation: a (svc); changed upstream of the failing nodes: near (core) and far (finance)",
		got)
}

func TestSummarizeValidationFailure_BreaksADepthTieById(t *testing.T) {
	got := SummarizeValidationFailure(10, failed("a"), []ChangedAncestor{
		{NodeID: "z", Project: "s", Depth: 1},
		{NodeID: "m", Project: "s", Depth: 1},
	})

	assert.Contains(t, got, "changed upstream of the failing nodes: m (s) and z (s)")
}

func TestSummarizeValidationFailure_ListsASharedAncestorOnceAtItsNearestDepth(t *testing.T) {
	// Two failing nodes reach the same changed ancestor: once directly, once
	// through a longer path. It is one upstream node, not two.
	got := SummarizeValidationFailure(10, failed("a", "b"), []ChangedAncestor{
		{NodeID: "x", Project: "finance", Depth: 4},
		{NodeID: "y", Project: "core", Depth: 2},
		{NodeID: "x", Project: "finance", Depth: 1},
	})

	assert.Contains(t, got, "changed upstream of the failing nodes: x (finance) and y (core)")
}

func TestSummarizeValidationFailure_DoesNotRepeatAFailedNodeAsUpstream(t *testing.T) {
	// b failed and so did its changed ancestor a: a is already named as failing.
	// Only a changed ancestor that did not fail adds information.
	got := SummarizeValidationFailure(10, failed("a", "b"), []ChangedAncestor{
		{NodeID: "a", Project: "svc", Depth: 1},
		{NodeID: "x", Project: "finance", Depth: 2},
	})

	assert.Equal(t,
		"2 of 10 nodes failed validation: a (svc) and b (svc); changed upstream of the failing nodes: x (finance)",
		got)
}

func TestSummarizeValidationFailure_DoesNotListASkippedNodeAsUpstream(t *testing.T) {
	// A skipped ancestor never ran: it is a consequence of the failure upstream
	// of it, not a change that broke anything.
	got := SummarizeValidationFailure(10, concat(failed("f"), skipped("s")), []ChangedAncestor{
		{NodeID: "s", Project: "svc", Depth: 1},
		{NodeID: "x", Project: "finance", Depth: 2},
	})

	assert.Contains(t, got, "changed upstream of the failing nodes: x (finance)")
	assert.NotContains(t, got, "s (svc)")
}

func TestSummarizeValidationFailure_OmitsTheUpstreamClauseWhenEveryAncestorFailed(t *testing.T) {
	got := SummarizeValidationFailure(10, failed("a", "b"), []ChangedAncestor{
		{NodeID: "a", Project: "svc", Depth: 1},
	})

	assert.Equal(t, "2 of 10 nodes failed validation: a (svc) and b (svc)", got)
}

func TestSummarizeValidationFailure_NamesAtMostThreeUpstreamNodesAndCountsTheRest(t *testing.T) {
	ancestors := make([]ChangedAncestor, 6)
	for i := range ancestors {
		ancestors[i] = ChangedAncestor{NodeID: fmt.Sprintf("u%d", i+1), Project: "s", Depth: i + 1}
	}

	got := SummarizeValidationFailure(10, failed("a"), ancestors)

	assert.Contains(t, got, "changed upstream of the failing nodes: u1 (s), u2 (s), u3 (s) and 3 more")
}

func TestSummarizeValidationFailure_SaysSoWhenNoNodeReportedAFailure(t *testing.T) {
	// The aggregate status said failed, but no per-node row survives.
	got := SummarizeValidationFailure(7, nil, nil)

	assert.Equal(t, "validation failed, but no per-node failure was recorded", got)
}

func TestSummarizeValidationFailure_DoesNotReorderTheCallersAncestors(t *testing.T) {
	in := []ChangedAncestor{
		{NodeID: "far", Depth: 3},
		{NodeID: "near", Depth: 1},
	}

	SummarizeValidationFailure(10, failed("a"), in)

	assert.Equal(t, "far", in[0].NodeID, "the ancestors also feed the rejection payload and must keep their order")
}

func TestSummarizeValidationFailure_DoesNotReorderTheCallersNodes(t *testing.T) {
	in := concat(skipped("s"), failed("f"))

	SummarizeValidationFailure(10, in, nil)

	assert.Equal(t, "s", in[0].NodeID)
}

// A stage can fail for thousands of nodes, each reaching many changed
// ancestors; the summary must stay linear in their number and cost no more to
// print than a handful of names.
func BenchmarkSummarizeValidationFailure(b *testing.B) {
	skippedIDs := make([]string, 5_000)
	for i := range skippedIDs {
		skippedIDs[i] = fmt.Sprintf("s%d", i)
	}
	nodes := concat(skipped(skippedIDs...), numberedNodes(10_000))
	ancestors := make([]ChangedAncestor, 50_000)
	for i := range ancestors {
		ancestors[i] = ChangedAncestor{NodeID: fmt.Sprintf("u%d", i%2_000), Project: "svc", Depth: i%7 + 1}
	}

	b.ReportAllocs()
	for b.Loop() {
		SummarizeValidationFailure(100_000, nodes, ancestors)
	}
}

func TestSummarizeSeedFailure_NamesTheSeedsThatDidNotBuild(t *testing.T) {
	got := SummarizeSeedFailure([]FailedNode{
		{NodeID: "seed_a", Project: "finance"},
		{NodeID: "seed_b", Project: "core"},
	})

	assert.Equal(t, "2 seeds did not build: seed_a (finance) and seed_b (core)", got)
}

func TestSummarizeSeedFailure_SingularForOneSeed(t *testing.T) {
	got := SummarizeSeedFailure([]FailedNode{{NodeID: "seed_a", Project: "finance"}})

	assert.Equal(t, "1 seed did not build: seed_a (finance)", got)
}

func TestSummarizeSeedFailure_NamesAtMostFiveAndCountsTheRest(t *testing.T) {
	got := SummarizeSeedFailure(numberedNodes(8))

	assert.Equal(t,
		"8 seeds did not build: n1 (svc), n2 (svc), n3 (svc), n4 (svc), n5 (svc) and 3 more",
		got)
}

func TestSummarizeSeedFailure_SaysSoWhenNoNodeReportedAFailure(t *testing.T) {
	assert.Equal(t, "seed build failed, but no per-node failure was recorded", SummarizeSeedFailure(nil))
}

func TestSummarizeCompileFailure_NamesWhatFailedToCompile(t *testing.T) {
	assert.Equal(t, "dbt compile failed for: core",
		SummarizeCompileFailure([]FailedNode{{NodeID: "core"}}))
	assert.Equal(t, "dbt compile failed for: core and finance",
		SummarizeCompileFailure([]FailedNode{{NodeID: "core"}, {NodeID: "finance"}}))
}

func TestSummarizeCompileFailure_SaysSoWhenNoNodeReportedAFailure(t *testing.T) {
	assert.Equal(t, "dbt compile failed, but no per-node failure was recorded", SummarizeCompileFailure(nil))
}

func TestSummarizeBuildFromProdFailure(t *testing.T) {
	assert.Equal(t,
		"Could not build analytics.b from its production table. Run it, then release again.",
		SummarizeBuildFromProdFailure([]string{"analytics.b"}))
	assert.Equal(t,
		"Could not build analytics.b, raw.c from their production tables. Run them, then release again.",
		SummarizeBuildFromProdFailure([]string{"analytics.b", "raw.c"}))
}

// The nodes are named in id order whatever order they are given in, so the
// same failure always reads the same.
func TestSummarizeBuildFromProdFailure_NamesTheNodesInIDOrder(t *testing.T) {
	ids := []string{"raw.c", "analytics.b"}

	got := SummarizeBuildFromProdFailure(ids)

	assert.Equal(t,
		"Could not build analytics.b, raw.c from their production tables. Run them, then release again.", got)
	assert.Equal(t, []string{"raw.c", "analytics.b"}, ids, "the caller's slice is left as it was")
}

func TestSummarizeBuildFromProdFailure_SaysNothingWhenNoBuildFailed(t *testing.T) {
	assert.Equal(t, "", SummarizeBuildFromProdFailure(nil))
}

// Up to maxNamedNodes nodes are all named; above it the first are named in id
// order and the rest counted, as every other summary does.
func TestSummarizeBuildFromProdFailure_NamesUpToTheCapAndCountsTheRest(t *testing.T) {
	// descendingIDs returns raw.t001 … raw.t<n> in reverse id order.
	descendingIDs := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("raw.t%03d", n-i)
		}
		return out
	}

	assert.Equal(t,
		"Could not build raw.t001, raw.t002, raw.t003, raw.t004, raw.t005 from their production tables. Run them, then release again.",
		SummarizeBuildFromProdFailure(descendingIDs(maxNamedNodes)), "at the cap every node is named")
	assert.Equal(t,
		"Could not build raw.t001, raw.t002, raw.t003, raw.t004, raw.t005 and 1 more from their production tables. Run them, then release again.",
		SummarizeBuildFromProdFailure(descendingIDs(maxNamedNodes+1)))
	assert.Equal(t,
		"Could not build raw.t001, raw.t002, raw.t003, raw.t004, raw.t005 and 295 more from their production tables. Run them, then release again.",
		SummarizeBuildFromProdFailure(descendingIDs(300)))
}

// A failed table check names each project whose Job failed, with the Job's
// own message when it gave one.
func TestSummarizeTableCheckFailure(t *testing.T) {
	assert.Equal(t,
		"Could not learn which tables production holds: the table check of other (warehouse_unreachable: connection refused) failed.",
		SummarizeTableCheckFailure([]FailedTableCheck{{Project: "other", Detail: "warehouse_unreachable: connection refused"}}))
	assert.Equal(t,
		"Could not learn which tables production holds: the table checks of finance (lookup_failed) and other failed.",
		SummarizeTableCheckFailure([]FailedTableCheck{{Project: "other"}, {Project: "finance", Detail: "lookup_failed"}}))
	assert.Equal(t,
		"Could not learn which tables production holds: the table check failed.",
		SummarizeTableCheckFailure(nil))
}
