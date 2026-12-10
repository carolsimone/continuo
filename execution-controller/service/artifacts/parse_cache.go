// Package artifacts is the single home for the S3 URI layout of the compile
// leg's dbt artifacts (manifest.json and the partial-parse cache). Both the
// application handler (service/handlers/compile_requested_handler.go) and the
// k8s adapter (adapters/k8s/client.go) build these addresses; centralizing
// the string layout here keeps the two call sites from drifting apart. These
// are pure string builders — no S3 client, no infrastructure import — but the
// addressing scheme itself is infrastructure vocabulary, so it lives in the
// service layer rather than domain.
package artifacts

import "strings"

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

// ManifestURI is the canonical S3 URI of a release's compiled manifest.json,
// stored by execution-controller from the compile Job's output the worker
// stages out, and later fetched by topology-controller.
func ManifestURI(bucket, project, releaseID string) string {
	return "s3://" + bucket + "/" + project + "/" + releaseID + "/manifest.json"
}
