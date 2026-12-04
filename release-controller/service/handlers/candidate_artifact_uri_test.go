package handlers

import (
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// The object a validation Job reads follows the node's type. A dbt model,
// snapshot or test reads the compiled SQL its compile Job stored beside its
// project's manifest, named by the node's id in that manifest
// (<project>/<manifest release>/compiled/<manifest unique id>.sql). A Python
// node reads the validation spec topology-controller writes
// (topologyartifact.CandidateObjectKey). A seed, an unknown-external node and a
// dbt node whose topology does not say where its compiled SQL is have none.
func TestCandidateArtifactURI_FollowsTheNodeType(t *testing.T) {
	for _, tc := range []struct {
		node release.Node
		want string
	}{
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-model", ProjectName: "svc", ManifestUniqueID: "model.svc.n", ManifestReleaseID: "rel-0"},
			"s3://continuo/svc/rel-0/compiled/model.svc.n.sql"},
		{release.Node{UniqueID: "svc.n_snap", NodeType: "dbt-snapshot", ProjectName: "svc", ManifestUniqueID: "snapshot.svc.n_snap", ManifestReleaseID: "r1"},
			"s3://continuo/svc/r1/compiled/snapshot.svc.n_snap.sql"},
		{release.Node{UniqueID: "test.svc.not_null_n_id.5f2a", NodeType: "dbt-test", ProjectName: "svc", ManifestUniqueID: "test.svc.not_null_n_id.5f2a", ManifestReleaseID: "r1"},
			"s3://continuo/svc/r1/compiled/test.svc.not_null_n_id.5f2a.sql"},
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-model", ProjectName: "svc"}, ""},
		{release.Node{UniqueID: "svc.n", NodeType: "python-node", ProjectName: "svc"}, "s3://continuo/candidate-sql/r1/candidate_svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "python-csv", ProjectName: "svc"}, "s3://continuo/candidate-sql/r1/candidate_svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "python-api", ProjectName: "svc"}, "s3://continuo/candidate-sql/r1/candidate_svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-seed", ProjectName: "svc", ManifestUniqueID: "seed.svc.n", ManifestReleaseID: "r1"}, ""},
		{release.Node{UniqueID: "raw.events", NodeType: "unknown-external"}, ""},
	} {
		got := candidateArtifactURI("continuo", "r1", tc.node)
		if got != tc.want {
			t.Errorf("%s %s: got %q, want %q", tc.node.NodeType, tc.node.UniqueID, got, tc.want)
		}
	}
}
