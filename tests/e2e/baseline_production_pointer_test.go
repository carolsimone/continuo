package e2e

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// baselineImageTagsFile holds the per-project dbt image tags written by
// provision-k8s-test-env.sh / setup.sh (bind-mounted at /app/tests/e2e). It is
// immutable setup metadata — the tag each dbt image is pushed to the local
// registry under — in IMAGE_TAG_PER_PROJECT form:
// "service-1=<tag>,service-2=<tag>,service-3=<tag>".
const baselineImageTagsFile = ".image-tags"

// seedBaselineProductionPointers (re)establishes every project's production
// pointer from the immutable deploy metadata. It is called before every consumer
// that reads per-project image tags (seedTopology, baselineProjects) so a prior
// release test's change to the production pointers — promotion rewriting a pointer, or the
// bootstrap test wiping the table — cannot break a later test's read. The
// baseline is rebuilt from setup metadata, never captured from the (test-mutated)
// table.
func seedBaselineProductionPointers(t *testing.T, ctx context.Context, clients *testClients) {
	t.Helper()
	for svc, tag := range baselineImageTags(t) {
		_, err := clients.releaseDB.ExecContext(ctx,
			`INSERT INTO production_pointers (project_name, release_id, manifest_s3_key, image_tag, image_digest, manifest_kind, updated_at)
			 VALUES ($1, $2, $3, $4, $5, 'dbt', now())
			 ON CONFLICT (project_name) DO UPDATE SET
			   release_id = EXCLUDED.release_id, manifest_s3_key = EXCLUDED.manifest_s3_key,
			   image_tag = EXCLUDED.image_tag, image_digest = EXCLUDED.image_digest,
			   manifest_kind = EXCLUDED.manifest_kind, updated_at = EXCLUDED.updated_at`,
			svc, e2eBaselineReleaseID, canonicalManifestS3URI(svc, e2eBaselineReleaseID), tag, recordedJobImage(t, svc+":"+tag).Digest())
		require.NoError(t, err, "seed the baseline production pointer of %s", svc)
	}
}

// baselineImageTags parses the per-project image tags from the
// IMAGE_TAG_PER_PROJECT env var, falling back to the bind-mounted .image-tags
// file. Format: comma-separated "project=tag" pairs.
func baselineImageTags(t *testing.T) map[string]string {
	t.Helper()
	spec := os.Getenv("IMAGE_TAG_PER_PROJECT")
	if spec == "" {
		b, err := os.ReadFile(baselineImageTagsFile)
		require.NoError(t, err,
			"read %s — provision-k8s-test-env.sh / setup.sh must write the per-project image tags", baselineImageTagsFile)
		spec = strings.TrimSpace(string(b))
	}
	tags := map[string]string{}
	for _, pair := range strings.Split(spec, ",") {
		kv := strings.SplitN(strings.TrimSpace(pair), "=", 2)
		require.Len(t, kv, 2, "malformed image-tag pair %q in %q", pair, spec)
		require.NotEmpty(t, kv[1], "empty image tag for %q", kv[0])
		tags[kv[0]] = kv[1]
	}
	require.NotEmpty(t, tags, "no per-project image tags found")
	return tags
}
