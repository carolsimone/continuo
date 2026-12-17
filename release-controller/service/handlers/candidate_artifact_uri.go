package handlers

import (
	"github.com/carolsimone/continuo/pkg/compileleg"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/topologyartifact"
	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// candidateArtifactURI is the S3 URI of the object a node's validation Job
// reads to build it in the candidate schema. A dbt model, snapshot or test
// reads the compiled SQL its project's compile Job stored (CompiledCodeKey,
// from the node's manifest id and the release whose compile wrote its
// manifest); the validation pod points its upstreams at the candidate schema
// itself. A seed's check reads the seed check file this release check's
// compile copied (compileleg.SeedCheckURI), which exists only for a seed read
// from the manifest that compile wrote: a seed of a project the check did not
// compile gets "", and its check confirms only that its table holds no row. A
// Python node reads the validation spec topology-controller writes under a key
// derived from the check id and the node (topologyartifact.CandidateObjectKey).
// Each of these sits in the release's tenant's folder. An unknown-external
// node and a dbt node whose topology names no manifest id or manifest release
// get "".
func candidateArtifactURI(bucket, tenant, releaseID string, n release.Node) string {
	t := pkg_model.NodeType(n.NodeType)
	if !t.IsValid() || t.IsExternal() {
		return ""
	}
	if t == pkg_model.NodeTypeDbtSeed {
		if n.ManifestUniqueID == "" || n.ManifestReleaseID != releaseID {
			return ""
		}
		return compileleg.SeedCheckURI(bucket, tenant, releaseID, n.ProjectName, n.ManifestUniqueID)
	}
	if t.Runtime() == pkg_model.NodeRuntimeDbt {
		if n.ManifestUniqueID == "" || n.ManifestReleaseID == "" {
			return ""
		}
		return CompiledCodeKey(bucket, tenant, n.ProjectName, n.ManifestReleaseID, n.ManifestUniqueID)
	}
	key := topologyartifact.CandidateObjectKey(tenant, releaseID, n.UniqueID, n.NodeType)
	if key == "" {
		return ""
	}
	return "s3://" + bucket + "/" + key
}
