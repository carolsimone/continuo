package handlers

import (
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/topologyartifact"
	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// candidateArtifactURI is the S3 URI of the object a node's validation Job
// reads to build it in the candidate schema. A dbt model, snapshot or test
// reads the compiled SQL its project's compile Job stored (CompiledCodeKey,
// from the node's manifest id and the release whose compile wrote its
// manifest); the validation pod points its upstreams at the candidate schema
// itself. A Python node reads the validation spec topology-controller writes
// under a key derived from the check id and the node
// (topologyartifact.CandidateObjectKey). A seed, an unknown-external node and a
// dbt node whose topology names no manifest id or manifest release get "".
func candidateArtifactURI(bucket, releaseID string, n release.Node) string {
	t := pkg_model.NodeType(n.NodeType)
	if !t.IsValid() || t == pkg_model.NodeTypeDbtSeed || t.IsExternal() {
		return ""
	}
	if t.Runtime() == pkg_model.NodeRuntimeDbt {
		if n.ManifestUniqueID == "" || n.ManifestReleaseID == "" {
			return ""
		}
		return CompiledCodeKey(bucket, n.ProjectName, n.ManifestReleaseID, n.ManifestUniqueID)
	}
	key := topologyartifact.CandidateObjectKey(releaseID, n.UniqueID, n.NodeType)
	if key == "" {
		return ""
	}
	return "s3://" + bucket + "/" + key
}
