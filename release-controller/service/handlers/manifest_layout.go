package handlers

import (
	"fmt"

	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
	"github.com/carolsimone/continuo/release-controller/domain/release"
)

// releaseTenant is the tenant of every release check: release-controller keeps
// no tenant on a release and publishes every leg under the default tenant, so
// the files of its releases sit in that tenant's folder.
const releaseTenant = events.DefaultTenantID

// odcsBundleName is the object name of a Python project's artifact: the
// bundle of its ODCS contracts, one per node.
const odcsBundleName = "odcs-bundle.json"

// ontologyFileName is the object name of the ontology project's artifact: the
// install's company ontology file.
const ontologyFileName = "ontology.yaml"

// CompiledCodeKey is the object a dbt project's compile Job stores one node's
// compiled SQL in, in the folder of the tenant's projects:
// s3://<bucket>/tenants/<tenant>/projects/<project>/<release_id>/compiled/<unique id>.sql,
// beside the manifest of the release whose compile wrote it, named by the node's
// id in that manifest (dbt's own unique_id).
func CompiledCodeKey(bucket, tenant, project, releaseID, manifestUniqueID string) string {
	return "s3://" + bucket + "/" + tenantfiles.ProjectKey(tenant, fmt.Sprintf("%s/%s/compiled/%s.sql", project, releaseID, manifestUniqueID))
}

// CanonicalManifestKey is the single source of the per-release artifact layout
// convention: s3://<bucket>/tenants/<tenant>/projects/<project>/<release_id>/manifest.json
// for a dbt project (stored by the compile leg, in the folder of the tenant's
// projects, sealed), and s3://<bucket>/<project>/<release_id>/odcs-bundle.json
// for a Python project and .../ontology.yaml for the ontology project (both
// uploaded by the owning repo's CI before POST /releases, and kept as
// uploaded).
func CanonicalManifestKey(bucket, tenant, project, releaseID string, kind release.ManifestKind) string {
	switch kind {
	case release.ManifestKindPython:
		return fmt.Sprintf("s3://%s/%s/%s/%s", bucket, project, releaseID, odcsBundleName)
	case release.ManifestKindOntology:
		return fmt.Sprintf("s3://%s/%s/%s/%s", bucket, project, releaseID, ontologyFileName)
	}
	return "s3://" + bucket + "/" + tenantfiles.ProjectKey(tenant, project+"/"+releaseID+"/manifest.json")
}
