package release

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
)

func TestSplitValidationFailures(t *testing.T) {
	results := []NodeOutcome{
		{NodeID: "analytics.b", Status: "failed"},
		{NodeID: "analytics.s", Status: "failed"},
		{NodeID: "analytics.c", Status: "skipped"},
		{NodeID: "analytics.d", Status: "ok"},
	}
	rebuilt := map[string]bool{"analytics.s": true, "analytics.c": true, "analytics.d": true}

	built, fromProd := splitValidationFailures(results, rebuilt)

	assert.Equal(t, []string{"analytics.s"}, built, "a failed node built from its own code")
	assert.Equal(t, []string{"analytics.b"}, fromProd, "a failed node built from its production table")
}

// A skipped node never ran, so it is neither a code failure nor a build from production that
// failed, wherever it would have been built from.
func TestSplitValidationFailures_SkippedAndOKNodesAreInNeitherList(t *testing.T) {
	results := []NodeOutcome{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "skipped"},
		{NodeID: "c", Status: "ok"},
		{NodeID: "d", Status: "skipped"},
	}

	built, fromProd := splitValidationFailures(results, map[string]bool{"a": true, "b": true})

	assert.Empty(t, built)
	assert.Empty(t, fromProd)
}

func TestSplitValidationFailures_NoResults(t *testing.T) {
	built, fromProd := splitValidationFailures(nil, nil)

	assert.Empty(t, built)
	assert.Empty(t, fromProd)
}

// Every status other than ok and skipped is a failure of the node itself.
func TestSplitValidationFailures_AnyOtherStatusIsAFailure(t *testing.T) {
	results := []NodeOutcome{
		{NodeID: "a", Status: "error"},
		{NodeID: "b", Status: ""},
	}

	built, fromProd := splitValidationFailures(results, map[string]bool{"a": true})

	assert.Equal(t, []string{"a"}, built)
	assert.Equal(t, []string{"b"}, fromProd)
}

// Both lists come out sorted by id whatever order the results arrive in.
func TestSplitValidationFailures_SortsBothListsWhateverTheInputOrder(t *testing.T) {
	rebuilt := map[string]bool{"m.y": true, "m.x": true}
	forward := []NodeOutcome{
		{NodeID: "c.b", Status: "failed"},
		{NodeID: "m.y", Status: "failed"},
		{NodeID: "c.a", Status: "failed"},
		{NodeID: "m.x", Status: "failed"},
	}
	backward := make([]NodeOutcome, len(forward))
	for i, r := range forward {
		backward[len(forward)-1-i] = r
	}

	for name, results := range map[string][]NodeOutcome{"forward": forward, "backward": backward} {
		t.Run(name, func(t *testing.T) {
			built, fromProd := splitValidationFailures(results, rebuilt)

			assert.Equal(t, []string{"m.x", "m.y"}, built)
			assert.Equal(t, []string{"c.a", "c.b"}, fromProd)
		})
	}
}

// DecideValidationRejection names a failed build from production apart from a
// failure of the release's code: when only builds from production failed it is
// upstream_build_from_prod_failed, and a code failure keeps validation_failed
// and drops the nodes built from production from the failing nodes.
func TestDecideValidationRejection(t *testing.T) {
	const summary = "2 of 4 nodes failed validation: m.s and m.t"
	// m.* nodes are built from their own code, c.* nodes built from production.
	rebuilt := map[string]bool{"m.s": true, "m.t": true, "m.u": true, "m.v": true}
	cases := []struct {
		name    string
		results []NodeOutcome
		failing []string
		want    ValidationRejection
	}{
		{
			name: "only builds from production failed",
			results: []NodeOutcome{
				{NodeID: "c.b", Status: "failed"},
				{NodeID: "c.a", Status: "failed"},
				{NodeID: "m.s", Status: NodeStatusSkipped},
				{NodeID: "m.u", Status: NodeStatusOK},
			},
			failing: []string{"c.b", "c.a", "m.s"},
			want: ValidationRejection{
				Reason:       pkg_model.RejectReasonUpstreamBuildFromProdFailed,
				Detail:       "Could not build c.a, c.b from their production tables. Run them, then release again.",
				FailingNodes: []string{"c.a", "c.b"},
			},
		},
		{
			name: "only built nodes failed",
			results: []NodeOutcome{
				{NodeID: "m.t", Status: "failed"},
				{NodeID: "m.s", Status: "failed"},
				{NodeID: "c.a", Status: NodeStatusOK},
			},
			failing: []string{"m.t", "m.s"},
			want: ValidationRejection{
				Reason:       pkg_model.RejectReasonValidationFailed,
				Detail:       summary,
				FailingNodes: []string{"m.s", "m.t"},
			},
		},
		{
			name: "nodes built from production and nodes built from code failed, with skipped dependants",
			results: []NodeOutcome{
				{NodeID: "c.a", Status: "failed"},
				{NodeID: "m.v", Status: NodeStatusSkipped},
				{NodeID: "m.s", Status: "failed"},
				{NodeID: "m.t", Status: NodeStatusSkipped},
				{NodeID: "m.u", Status: NodeStatusOK},
			},
			failing: []string{"m.v", "c.a", "m.t", "m.s"},
			want: ValidationRejection{
				Reason:       pkg_model.RejectReasonValidationFailed,
				Detail:       summary + ". Could not build c.a from its production table. Run it, then release again.",
				FailingNodes: []string{"m.s", "m.t", "m.v"},
			},
		},
		{
			name: "only skipped and passed nodes",
			results: []NodeOutcome{
				{NodeID: "c.a", Status: NodeStatusOK},
				{NodeID: "m.s", Status: NodeStatusSkipped},
			},
			failing: []string{"m.s"},
			want: ValidationRejection{
				Reason:       pkg_model.RejectReasonValidationFailed,
				Detail:       summary,
				FailingNodes: []string{"m.s"},
			},
		},
		{
			name:    "no stored result",
			results: nil,
			failing: nil,
			want: ValidationRejection{
				Reason: pkg_model.RejectReasonValidationFailed,
				Detail: summary,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, DecideValidationRejection(tc.results, rebuilt, nil, tc.failing, summary))
		})
	}
}

// The failing nodes and the nodes built from production the detail names come out in id order,
// whatever order the results and the failing nodes arrive in.
func TestDecideValidationRejection_SortsWhateverTheInputOrder(t *testing.T) {
	rebuilt := map[string]bool{"m.x": true, "m.y": true}
	results := []NodeOutcome{
		{NodeID: "c.b", Status: "failed"},
		{NodeID: "m.y", Status: "failed"},
		{NodeID: "c.a", Status: "failed"},
		{NodeID: "m.x", Status: "failed"},
	}
	failing := []string{"m.y", "c.b", "m.x", "c.a"}
	reversed := func(ids []string) []string {
		out := slices.Clone(ids)
		slices.Reverse(out)
		return out
	}

	forward := DecideValidationRejection(results, rebuilt, nil, failing, "summary")
	backward := DecideValidationRejection(
		[]NodeOutcome{results[3], results[2], results[1], results[0]}, rebuilt, nil, reversed(failing), "summary")

	want := ValidationRejection{
		Reason:       pkg_model.RejectReasonValidationFailed,
		Detail:       "summary. Could not build c.a, c.b from their production tables. Run them, then release again.",
		FailingNodes: []string{"m.x", "m.y"},
	}
	assert.Equal(t, want, forward)
	assert.Equal(t, want, backward)
	assert.Equal(t, []string{"m.y", "c.b", "m.x", "c.a"}, failing, "the caller's slice is left as it was")
}

// A node the check built from its code only because production has no table
// for it is an unchanged upstream: its failure is not the release's code, so
// it rejects like a failed build from production, with its own sentence.
func TestDecideValidationRejection_AMissingUpstreamThatFailsIsNotTheReleasesCode(t *testing.T) {
	rebuilt := map[string]bool{"m.s": true, "f.b": true, "f.c": true}
	missing := map[string]bool{"f.b": true, "f.c": true}

	onlyMissing := DecideValidationRejection(
		[]NodeOutcome{{NodeID: "f.b", Status: "failed"}, {NodeID: "m.s", Status: NodeStatusSkipped}},
		rebuilt, missing, []string{"f.b", "m.s"}, "summary")
	assert.Equal(t, ValidationRejection{
		Reason:       pkg_model.RejectReasonUpstreamBuildFromProdFailed,
		Detail:       "Could not build f.b from its code, and production has no table for it. Run it, then release again.",
		FailingNodes: []string{"f.b"},
	}, onlyMissing)

	withACopy := DecideValidationRejection(
		[]NodeOutcome{{NodeID: "f.b", Status: "failed"}, {NodeID: "f.c", Status: "failed"}, {NodeID: "c.a", Status: "failed"}},
		rebuilt, missing, []string{"f.b", "f.c", "c.a"}, "summary")
	assert.Equal(t, ValidationRejection{
		Reason: pkg_model.RejectReasonUpstreamBuildFromProdFailed,
		Detail: "Could not build c.a from its production table. Run it, then release again. " +
			"Could not build f.b, f.c from their code, and production has no tables for them. Run them, then release again.",
		FailingNodes: []string{"c.a", "f.b", "f.c"},
	}, withACopy)

	withTheRelease := DecideValidationRejection(
		[]NodeOutcome{{NodeID: "f.b", Status: "failed"}, {NodeID: "m.s", Status: "failed"}},
		rebuilt, missing, []string{"f.b", "m.s"}, "summary")
	assert.Equal(t, ValidationRejection{
		Reason:       pkg_model.RejectReasonValidationFailed,
		Detail:       "summary. Could not build f.b from its code, and production has no table for it. Run it, then release again.",
		FailingNodes: []string{"m.s"},
	}, withTheRelease)
}
