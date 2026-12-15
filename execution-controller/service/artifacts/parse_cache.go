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
)

// ParseCacheProdURI is the canonical S3 URI of the prod-context partial-parse
// artifact. Keyed by (project, image), NOT release: cache validity is a
// property of the image + env, not of the release that first shipped it. The
// image is named by its digest when the release named one, written with "-"
// for ":" (sha256-<hex>) so the key holds no colon, and by its tag otherwise,
// so two images that share a tag never share a cache.
func ParseCacheProdURI(bucket, project, imageTag, imageDigest string) string {
	return "s3://" + bucket + "/" + parseCacheProdKey(project, imageTag, imageDigest)
}

// parseCacheProdKey is the key, in the bucket, of the prod-context parse
// cache of project's image, which its stamp name names too.
func parseCacheProdKey(project, imageTag, imageDigest string) string {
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
func ParseCacheCandidateURI(bucket, project, releaseID string) string {
	return "s3://" + bucket + "/" + project + "/" + releaseID + "/partial_parse.candidate.msgpack"
}

// The stamp names of the files a compile Job produces, which the worker
// stamps each file under as it stages it out and the recipes that read a
// file name it by, so a file of another project, release or path never
// matches: each path starts with the project, and the parse cache of an
// image, which every release of that image shares, belongs to no release.

// ParseCacheProdStampName is the stamp name of the prod-context parse cache of
// project's image (ParseCacheProdURI).
func ParseCacheProdStampName(project, imageTag, imageDigest string) recipe.StampName {
	return recipe.StampName{Path: parseCacheProdKey(project, imageTag, imageDigest)}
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

// CompileExtrasStampName is the stamp name of the compile extras of project's
// release.
func CompileExtrasStampName(project, releaseID string) recipe.StampName {
	return recipe.StampName{Release: releaseID, Path: project + "/compile-extras.json"}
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
// uri, s3://<bucket>/<project>/<release_id>/compiled/<member>: the member of
// the compiled code archive of the project and release whose compile stored
// it, which is not the validating release for a node of a project that
// release does not compile. A uri of another shape is an error, never an
// empty name: an input continuo's runtime reads with no stamp name goes
// unchecked.
func CompiledSQLStampName(uri string) (recipe.StampName, error) {
	key, ok := strings.CutPrefix(uri, "s3://")
	parts := strings.Split(key, "/")
	if !ok || len(parts) != 5 || parts[3] != CompiledFolder || slices.Contains(parts, "") {
		return recipe.StampName{}, fmt.Errorf("%q is no place of a node's compiled SQL, s3://<bucket>/<project>/<release_id>/%s/<file>", uri, CompiledFolder)
	}
	return CompiledCodeStampName(parts[1], parts[2]).Member(parts[4]), nil
}

// seedChecksFolderName is the last part of the stamp path of a release's seed
// check files.
const seedChecksFolderName = "seed-checks"

// SeedChecksStampName is the stamp name of the seed checks archive of
// project's release, each seed's check file a member of it: the worker stamps
// the member <seed unique id>.json under SeedChecksStampName(...).Member of
// that name, which the seed's check names it by.
func SeedChecksStampName(project, releaseID string) recipe.StampName {
	return recipe.StampName{Release: releaseID, Path: project + "/" + seedChecksFolderName}
}

// SeedCheckStampName is the stamp name of the seed check file stored at uri,
// s3://<bucket>/seed-checks/<release_id>/<project>/<member>
// (compileleg.SeedCheckURI). A uri of another shape is an error.
func SeedCheckStampName(uri string) (recipe.StampName, error) {
	key, ok := strings.CutPrefix(uri, "s3://")
	parts := strings.Split(key, "/")
	if !ok || len(parts) != 5 || parts[1] != seedChecksFolderName || slices.Contains(parts, "") {
		return recipe.StampName{}, fmt.Errorf("%q is no place of a seed check file, s3://<bucket>/%s/<release_id>/<project>/<file>", uri, seedChecksFolderName)
	}
	return SeedChecksStampName(parts[3], parts[2]).Member(parts[4]), nil
}

// ManifestURI is the canonical S3 URI of a release's compiled manifest.json,
// stored by execution-controller from the compile Job's output the worker
// stages out, and later fetched by topology-controller.
func ManifestURI(bucket, project, releaseID string) string {
	return "s3://" + bucket + "/" + project + "/" + releaseID + "/manifest.json"
}
