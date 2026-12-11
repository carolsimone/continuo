// Package artifacts is the single home for the S3 URI layout of the compile
// leg's dbt artifacts (manifest.json and the partial-parse cache). Both the
// application handler (service/handlers/compile_requested_handler.go) and the
// k8s adapter (adapters/k8s/client.go) build these addresses; centralizing
// the string layout here keeps the two call sites from drifting apart. These
// are pure string builders — no S3 client, no infrastructure import — but the
// addressing scheme itself is infrastructure vocabulary, so it lives in the
// service layer rather than domain.
package artifacts

import (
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
	return "s3://" + bucket + "/" + project + "/parse-cache/" + ParseCacheImage(imageTag, imageDigest) + "/partial_parse.msgpack"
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

// ParseCacheProdStamp is the stamp name of the prod-context parse cache of
// project's image (ParseCacheProdURI).
func ParseCacheProdStamp(project, imageTag, imageDigest string) recipe.Stamp {
	return recipe.Stamp{Path: project + "/parse-cache/" + ParseCacheImage(imageTag, imageDigest) + "/partial_parse.msgpack"}
}

// ParseCacheCandidateStamp is the stamp name of the candidate-context parse
// cache of project's release (ParseCacheCandidateURI).
func ParseCacheCandidateStamp(project, releaseID string) recipe.Stamp {
	return recipe.Stamp{Release: releaseID, Path: project + "/partial_parse.candidate.msgpack"}
}

// ManifestStamp is the stamp name of the manifest of project's release
// (ManifestURI).
func ManifestStamp(project, releaseID string) recipe.Stamp {
	return recipe.Stamp{Release: releaseID, Path: project + "/manifest.json"}
}

// CompileExtrasStamp is the stamp name of the compile extras of project's
// release.
func CompileExtrasStamp(project, releaseID string) recipe.Stamp {
	return recipe.Stamp{Release: releaseID, Path: project + "/compile-extras.json"}
}

// CompiledCodeStamp is the stamp name of the compiled code archive of
// project's release, each node's compiled SQL a member of it: the worker
// stamps the member <unique id>.sql under CompiledCodeStamp(...).Member of
// that name, which a validation of the node names it by.
func CompiledCodeStamp(project, releaseID string) recipe.Stamp {
	return recipe.Stamp{Release: releaseID, Path: project + "/compiled"}
}

// ManifestURI is the canonical S3 URI of a release's compiled manifest.json,
// stored by execution-controller from the compile Job's output the worker
// stages out, and later fetched by topology-controller.
func ManifestURI(bucket, project, releaseID string) string {
	return "s3://" + bucket + "/" + project + "/" + releaseID + "/manifest.json"
}
