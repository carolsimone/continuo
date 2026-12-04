package artifacts_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/stretchr/testify/assert"
)

func TestParseCacheURIs(t *testing.T) {
	assert.Equal(t, "s3://b/svc/parse-cache/tag1/partial_parse.msgpack",
		artifacts.ParseCacheProdURI("b", "svc", "tag1", ""))
	assert.Equal(t, "s3://b/svc/rel-1/partial_parse.candidate.msgpack",
		artifacts.ParseCacheCandidateURI("b", "svc", "rel-1"))
}

// The production parse cache belongs to one image: its digest when the
// release named one (":" written "-", so the key holds no colon), else its
// tag, so two images that share a tag never share a cache.
func TestParseCacheProdURI_IsKeyedByTheImagesDigestWhenItHasOne(t *testing.T) {
	assert.Equal(t, "s3://b/svc/parse-cache/sha256-6553655365536553655365536553655365536553655365536553655365536553/partial_parse.msgpack",
		artifacts.ParseCacheProdURI("b", "svc", "tag1", "sha256:6553655365536553655365536553655365536553655365536553655365536553"))
	assert.Equal(t, "s3://b/svc/parse-cache/tag1/partial_parse.msgpack",
		artifacts.ParseCacheProdURI("b", "svc", "tag1", ""))
}

func TestManifestURI(t *testing.T) {
	assert.Equal(t, "s3://b/svc/rel-1/manifest.json",
		artifacts.ManifestURI("b", "svc", "rel-1"))
}
