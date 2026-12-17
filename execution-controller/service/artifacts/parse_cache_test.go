package artifacts_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseCacheURIs(t *testing.T) {
	assert.Equal(t, "s3://b/tenants/acme/projects/svc/parse-cache/tag1/partial_parse.msgpack",
		artifacts.ParseCacheProdURI("b", "acme", "svc", "tag1", ""))
	assert.Equal(t, "s3://b/tenants/acme/projects/svc/rel-1/partial_parse.candidate.msgpack",
		artifacts.ParseCacheCandidateURI("b", "acme", "svc", "rel-1"))
}

// The production parse cache belongs to one image: its digest when the
// release named one (":" written "-", so the key holds no colon), else its
// tag, so two images that share a tag never share a cache.
func TestParseCacheProdURI_IsKeyedByTheImagesDigestWhenItHasOne(t *testing.T) {
	assert.Equal(t, "s3://b/tenants/acme/projects/svc/parse-cache/sha256-6553655365536553655365536553655365536553655365536553655365536553/partial_parse.msgpack",
		artifacts.ParseCacheProdURI("b", "acme", "svc", "tag1", "sha256:6553655365536553655365536553655365536553655365536553655365536553"))
	assert.Equal(t, "s3://b/tenants/acme/projects/svc/parse-cache/tag1/partial_parse.msgpack",
		artifacts.ParseCacheProdURI("b", "acme", "svc", "tag1", ""))
	assert.Equal(t, "svc/parse-cache/tag1/partial_parse.msgpack", artifacts.ParseCacheProdStampName("svc", "tag1", "").Path,
		"the stamp name names the cache's path in the tenant's projects, never its tenant")
}

func TestManifestURI(t *testing.T) {
	assert.Equal(t, "s3://b/tenants/acme/projects/svc/rel-1/manifest.json",
		artifacts.ManifestURI("b", "acme", "svc", "rel-1"))
}

// A node's compiled SQL is named after the place it is stored: the project and
// the release whose compile stamped it, which is not the validating release
// for a node of a project that release does not compile. A place of any other
// shape names no stamp, so the validation fails rather than read it
// unchecked.
func TestCompiledSQLStampName_NamesTheReleaseWhoseCompileStoredIt(t *testing.T) {
	got, err := artifacts.CompiledSQLStampName("s3://b/tenants/acme/projects/finance/rel-41/compiled/model.finance.fct_revenue.sql")
	require.NoError(t, err)
	assert.Equal(t, artifacts.CompiledCodeStampName("finance", "rel-41").Member("model.finance.fct_revenue.sql"), got)

	for _, uri := range []string{
		"",
		"tenants/acme/projects/finance/rel-41/compiled/model.finance.fct_revenue.sql",
		"s3://b/finance/rel-41/compiled/model.finance.fct_revenue.sql",
		"s3://b/tenants/acme/projects/finance/rel-41/model.finance.fct_revenue.sql",
		"s3://b/tenants/acme/projects/finance/rel-41/compiled/",
		"s3://b/tenants/acme/projects//rel-41/compiled/x.sql",
		"s3://b/tenants/acme/projects/finance//compiled/x.sql",
		"s3://b/tenants/acme/projects/finance/rel-41/compiled/sub/x.sql",
		"s3://b/tenants//projects/finance/rel-41/compiled/x.sql",
		"s3://b/tenants/acme/other/finance/rel-41/compiled/x.sql",
		"s3://b/tenants/acme/candidate-sql/rel-41/fx_csv.json",
	} {
		_, err := artifacts.CompiledSQLStampName(uri)
		assert.Error(t, err, uri)
	}
}
