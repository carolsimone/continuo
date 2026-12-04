package handlers

import (
	"encoding/json"
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// A check created before topology artifacts stored each Python node's validation
// spec URI inline, as topology-controller built it, and the spec objects stay at
// those URIs. Validation and rejection derive the URIs per check instead; this
// pins that the derived URI is the one the check stored, for every Python node
// type and for a seed, which has none.
func TestCandidateArtifactURI_EqualsTheURIsLegacyChecksStored(t *testing.T) {
	const legacy = `[
	  {"unique_id":"core.fx","node_type":"dbt-seed","candidate_artifact_uri":""},
	  {"unique_id":"py.score","node_type":"python-node","candidate_artifact_uri":"s3://continuo/candidate-sql/rel-7/candidate_py.score.json"},
	  {"unique_id":"py.rates_csv","node_type":"python-csv","candidate_artifact_uri":"s3://continuo/candidate-sql/rel-7/candidate_py.rates_csv.json"},
	  {"unique_id":"api.rates","node_type":"python-api","candidate_artifact_uri":"s3://continuo/candidate-sql/rel-7/candidate_api.rates.json"}
	]`
	var nodes []struct {
		UniqueID string `json:"unique_id"`
		NodeType string `json:"node_type"`
		URI      string `json:"candidate_artifact_uri"`
	}
	if err := json.Unmarshal([]byte(legacy), &nodes); err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		got := candidateArtifactURI("continuo", "rel-7", release.Node{UniqueID: n.UniqueID, NodeType: n.NodeType})
		if got != n.URI {
			t.Errorf("%s (%s): derived %q, the check stored %q", n.UniqueID, n.NodeType, got, n.URI)
		}
	}
}
