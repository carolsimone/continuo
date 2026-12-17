package handlers

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// The object a validation Job reads follows the node's type. A dbt model,
// snapshot or test reads the compiled SQL its compile Job stored beside its
// project's manifest, named by the node's id in that manifest
// (<project>/<manifest release>/compiled/<manifest unique id>.sql in the folder
// of the tenant's projects). A Python node reads the validation spec
// topology-controller writes (topologyartifact.CandidateObjectKey). Each sits
// in the release's tenant's folder. A seed read from the manifest this
// check's compile wrote reads the seed check file that compile copied; a seed
// read from another release's manifest, an unknown-external node and a dbt
// node whose topology does not say where its compiled SQL is have none.
func TestCandidateArtifactURI_FollowsTheNodeType(t *testing.T) {
	for _, tc := range []struct {
		node release.Node
		want string
	}{
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-model", ProjectName: "svc", ManifestUniqueID: "model.svc.n", ManifestReleaseID: "rel-0"},
			"s3://continuo/tenants/acme/projects/svc/rel-0/compiled/model.svc.n.sql"},
		{release.Node{UniqueID: "svc.n_snap", NodeType: "dbt-snapshot", ProjectName: "svc", ManifestUniqueID: "snapshot.svc.n_snap", ManifestReleaseID: "r1"},
			"s3://continuo/tenants/acme/projects/svc/r1/compiled/snapshot.svc.n_snap.sql"},
		{release.Node{UniqueID: "test.svc.not_null_n_id.5f2a", NodeType: "dbt-test", ProjectName: "svc", ManifestUniqueID: "test.svc.not_null_n_id.5f2a", ManifestReleaseID: "r1"},
			"s3://continuo/tenants/acme/projects/svc/r1/compiled/test.svc.not_null_n_id.5f2a.sql"},
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-model", ProjectName: "svc"}, ""},
		{release.Node{UniqueID: "svc.n", NodeType: "python-node", ProjectName: "svc"}, "s3://continuo/tenants/acme/candidate-sql/r1/candidate_svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "python-csv", ProjectName: "svc"}, "s3://continuo/tenants/acme/candidate-sql/r1/candidate_svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "python-api", ProjectName: "svc"}, "s3://continuo/tenants/acme/candidate-sql/r1/candidate_svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-seed", ProjectName: "svc", ManifestUniqueID: "seed.svc.n", ManifestReleaseID: "r1"},
			"s3://continuo/tenants/acme/seed-checks/r1/svc/seed.svc.n.json"},
		{release.Node{UniqueID: "svc.n", NodeType: "dbt-seed", ProjectName: "svc", ManifestUniqueID: "seed.svc.n", ManifestReleaseID: "rel-0"}, ""},
		{release.Node{UniqueID: "raw.events", NodeType: "unknown-external"}, ""},
	} {
		got := candidateArtifactURI("continuo", "acme", "r1", tc.node)
		if got != tc.want {
			t.Errorf("%s %s: got %q, want %q", tc.node.NodeType, tc.node.UniqueID, got, tc.want)
		}
	}
}

// The compile Job stores each node's compiled SQL in the compiled/ folder
// beside the manifest it uploads (execution-controller's besideManifest), and
// that manifest sits at CanonicalManifestKey. CompiledCodeKey must name the same
// folder, so a node's validation reads the object its compile stored.
func TestCompiledCodeKey_SitsInTheCompiledFolderBesideTheManifest(t *testing.T) {
	manifest := CanonicalManifestKey("continuo", "acme", "svc", "rel-0", release.ManifestKindDbt)
	folder, ok := strings.CutSuffix(manifest, "/manifest.json")
	if !ok {
		t.Fatalf("manifest key %q does not end in /manifest.json", manifest)
	}
	got := CompiledCodeKey("continuo", "acme", "svc", "rel-0", "model.svc.orders")
	if want := folder + "/compiled/model.svc.orders.sql"; got != want {
		t.Errorf("CompiledCodeKey = %q, want %q", got, want)
	}
}
