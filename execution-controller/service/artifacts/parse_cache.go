// Package artifacts is the single home for the S3 URI layout of the compile
// leg's dbt artifacts (manifest.json, the partial-parse caches and each node's
// compiled SQL) and of the stamp names the worker stamps them under. Both the
// application handler (service/handlers/compile_requested_handler.go) and the
// recipe builder (adapters/recipes) build these addresses; centralizing the
// string layout here keeps the two call sites from drifting apart. These
// are pure string builders — no S3 client, no infrastructure import — but the
// addressing scheme itself is infrastructure vocabulary, so it lives in the
// service layer rather than domain.
package artifacts

import (
	"fmt"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// ParseCacheProdURI is the canonical S3 URI of the prod-context partial-parse
// artifact. Keyed by (project, image), NOT release: cache validity is a
// property of the image + env, not of the release that first shipped it. The
// image is named by its digest when the release named one, written with "-"
// for ":" (sha256-<hex>) so the key holds no colon, and by its tag otherwise,
// so two images that share a tag never share a cache.
func ParseCacheProdURI(bucket, tenant, project, imageTag, imageDigest string) string {
	return "s3://" + bucket + "/" + tenantfiles.ProjectKey(tenant, parseCacheProdPath(project, imageTag, imageDigest))
}

// parseCacheProdPath is the path, in the folder of the tenant's projects, of
// the prod-context parse cache of project's image, which its stamp name names
// too.
func parseCacheProdPath(project, imageTag, imageDigest string) string {
	return project + "/parse-cache/" + ParseCacheImage(imageTag, imageDigest) + "/partial_parse.msgpack"
}

// ParseCacheImage is how the prod-context parse cache's address names its
// image: by its digest, with "-" for ":", when the release named one, and by
// its tag otherwise.
func ParseCacheImage(imageTag, imageDigest string) string {
	if imageDigest != "" {
		return strings.ReplaceAll(imageDigest, ":", "-")
	}
	return imageTag
}

// ParseCacheCandidateURI is the canonical S3 URI of the candidate-context
// partial-parse artifact — a sibling of the release's manifest.json, because
// DBT_TARGET_SCHEMA embeds the per-release candidate schema.
func ParseCacheCandidateURI(bucket, tenant, project, releaseID string) string {
	return "s3://" + bucket + "/" + tenantfiles.ProjectKey(tenant, project+"/"+releaseID+"/partial_parse.candidate.msgpack")
}

// The stamp names of the files a compile Job produces that the worker stamps,
// all but the compile extras, which a container without a secret role writes.
// The worker stamps each file under its name as it stages it out, and the
// recipes that read a file name it by that name, so a file of another project,
// release or path never matches: each path starts with the project, and the
// parse cache of an image, which every release of that image shares, belongs
// to no release.

// ParseCacheProdStampName is the stamp name of the prod-context parse cache of
// project's image (ParseCacheProdURI).
func ParseCacheProdStampName(project, imageTag, imageDigest string) recipe.StampName {
	return recipe.StampName{Path: parseCacheProdPath(project, imageTag, imageDigest)}
}

// ParseCacheCandidateStampName is the stamp name of the candidate-context parse
// cache of project's release (ParseCacheCandidateURI).
func ParseCacheCandidateStampName(project, releaseID string) recipe.StampName {
	return recipe.StampName{Release: releaseID, Path: project + "/partial_parse.candidate.msgpack"}
}

// ManifestStampName is the stamp name of the manifest of project's release
// (ManifestURI).
func ManifestStampName(project, releaseID string) recipe.StampName {
	return recipe.StampName{Release: releaseID, Path: project + "/manifest.json"}
}

// CompiledFolder is the folder of a release's compiled code, beside its
// manifest: execution-controller stores each member of the compile's compiled
// code archive in it, one object per node.
const CompiledFolder = "compiled"

// CompiledCodeStampName is the stamp name of the compiled code archive of
// project's release, each node's compiled SQL a member of it: the worker
// stamps the member <unique id>.sql under CompiledCodeStampName(...).Member of
// that name, which a validation of the node names it by.
func CompiledCodeStampName(project, releaseID string) recipe.StampName {
	return recipe.StampName{Release: releaseID, Path: project + "/" + CompiledFolder}
}

// CompiledSQLStampName is the stamp name of the node's compiled SQL stored at
// uri, s3://<bucket>/tenants/<tenant>/projects/<project>/<release_id>/compiled/<member>:
// the member of the compiled code archive of the project and release whose
// compile stored it, which is not the validating release for a node of a
// project that release does not compile. A uri of another shape is an error,
// never an empty name: an input continuo's runtime reads with no stamp name
// goes unchecked.
func CompiledSQLStampName(uri string) (recipe.StampName, error) {
	key, ok := strings.CutPrefix(uri, "s3://")
	parts := strings.Split(key, "/")
	if !ok || len(parts) != 8 || parts[1]+"/" != tenantfiles.Root || parts[3] != tenantfiles.ProjectsFolder || parts[6] != CompiledFolder ||
		slices.Contains(parts, "") {
		return recipe.StampName{}, fmt.Errorf("%q is no place of a node's compiled SQL, s3://<bucket>/%s<tenant>/projects/<project>/<release_id>/%s/<file>",
			uri, tenantfiles.Root, CompiledFolder)
	}
	return CompiledCodeStampName(parts[4], parts[5]).Member(parts[7]), nil
}

// ManifestURI is the canonical S3 URI of a release's compiled manifest.json,
// in the folder of its tenant's projects, stored by execution-controller from
// the compile Job's output the worker stages out, and later fetched by
// topology-controller.
func ManifestURI(bucket, tenant, project, releaseID string) string {
	return "s3://" + bucket + "/" + tenantfiles.ProjectKey(tenant, project+"/"+releaseID+"/manifest.json")
}
