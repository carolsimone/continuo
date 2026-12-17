//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/release-controller/adapters/postgres"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProductionPointerRepository_UpsertListGet(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewProductionPointerRepository(db)
	ctx := context.Background()

	now := time.Unix(1_000_000, 0).UTC()

	svcA := release.NewProductionPointer("svc-a", "sha-1", "s3://bucket/svc-a/v1.json", release.Image{Tag: "image-a:sha-1"}, release.ManifestKindDbt, now)
	svcB := release.NewProductionPointer("svc-b", "sha-2", "s3://bucket/svc-b/v1.json", release.Image{Tag: "image-b:sha-2"}, release.ManifestKindDbt, now)

	require.NoError(t, repo.Upsert(ctx, svcA))
	require.NoError(t, repo.Upsert(ctx, svcB))

	// List returns both rows.
	all, err := repo.List(ctx)
	require.NoError(t, err)
	assert.Len(t, all, 2)

	// Re-upserting svc-a with new values is idempotent on the primary key
	// and updates the row; the list length stays at 2.
	updatedA := release.NewProductionPointer("svc-a", "sha-99", "s3://bucket/svc-a/v2.json",
		release.Image{Tag: "image-a:sha-99", Digest: "sha256:c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3"}, release.ManifestKindDbt, now.Add(time.Hour))
	require.NoError(t, repo.Upsert(ctx, updatedA))

	all, err = repo.List(ctx)
	require.NoError(t, err)
	assert.Len(t, all, 2, "re-upsert must not insert a duplicate row")

	// Get returns the updated values for svc-a.
	got, err := repo.Get(ctx, "svc-a")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "sha-99", got.ReleaseID())
	assert.Equal(t, "s3://bucket/svc-a/v2.json", got.ManifestS3Key())
	assert.Equal(t, release.Image{Tag: "image-a:sha-99", Digest: "sha256:c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3"}, got.Image())

	// A later release without a digest clears it: the pointer names that
	// release's image, by tag alone.
	byTag := release.NewProductionPointer("svc-a", "sha-100", "s3://bucket/svc-a/v3.json", release.Image{Tag: "image-a:sha-100"},
		release.ManifestKindDbt, now.Add(2*time.Hour))
	require.NoError(t, repo.Upsert(ctx, byTag))
	got, err = repo.Get(ctx, "svc-a")
	require.NoError(t, err)
	assert.Equal(t, release.Image{Tag: "image-a:sha-100"}, got.Image())
	require.NoError(t, repo.Upsert(ctx, updatedA))

	// Get for a missing project returns (nil, nil) — not an error.
	missing, err := repo.Get(ctx, "svc-does-not-exist")
	require.NoError(t, err)
	assert.Nil(t, missing)

	// manifest_kind survives the Upsert -> Get roundtrip.
	pointerPy := release.NewProductionPointer("svc-py", "rel-1", "s3://b/svc-py/rel-1/odcs-bundle.json", release.Image{Tag: "img:1"},
		release.ManifestKindPython, now)

	require.NoError(t, repo.Upsert(ctx, pointerPy))
	gotPy, err := repo.Get(ctx, "svc-py")
	require.NoError(t, err)
	require.NotNil(t, gotPy)
	assert.Equal(t, release.ManifestKindPython, gotPy.ManifestKind())
}

// TestProductionPointerRepository_StoresAnOntologyProject proves production_pointers accepts
// a row of the kind ontology and returns it, and still refuses a kind no
// release can carry.
func TestProductionPointerRepository_StoresAnOntologyProject(t *testing.T) {
	db := openTestDB(t)
	repo := postgres.NewProductionPointerRepository(db)
	ctx := context.Background()
	now := time.Unix(1_000_000, 0).UTC()

	require.NoError(t, repo.Upsert(ctx, release.NewProductionPointer("company-ontology", "rel-1",
		"s3://b/company-ontology/rel-1/ontology.yaml", release.Image{Tag: "img:1"},
		release.ManifestKindOntology, now)))
	got, err := repo.Get(ctx, "company-ontology")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, release.ManifestKindOntology, got.ManifestKind())

	_, err = db.ExecContext(ctx, `INSERT INTO production_pointers (project_name, release_id, manifest_s3_key, image_tag, manifest_kind)
		VALUES ('svc-bogus', 'rel-1', 's3://b/tenants/default/projects/svc-bogus/rel-1/manifest.json', 'img:1', 'bogus')`)
	require.Error(t, err, "the constraint accepts only the kinds a release can carry")
	assert.Contains(t, err.Error(), "production_pointers_manifest_kind_check")
}

// TestProjectsWithKind_ListsThePythonProjects writes production_pointers rows of its
// own, in reverse name order, and reads them back by kind. It deletes only the rows
// it wrote, so rows other tests left in the table stay.
func TestProjectsWithKind_ListsThePythonProjects(t *testing.T) {
	db := connectTestDB(t)
	// One connection, with index scans off, makes a query that does not sort
	// return the rows in the order they were written: the rows below are
	// written in reverse name order, so only an ORDER BY returns them sorted.
	db.SetMaxOpenConns(1)
	for _, setting := range []string{"enable_indexscan", "enable_indexonlyscan", "enable_bitmapscan"} {
		_, err := db.Exec("SET " + setting + " = off")
		require.NoError(t, err)
	}
	repo := postgres.NewProductionPointerRepository(db)
	ctx := context.Background()
	now := time.Unix(1_000_000, 0).UTC()

	const prefix = "kind-test-"
	rows := []struct {
		name string
		kind release.ManifestKind
	}{
		{prefix + "py-c", release.ManifestKindPython},
		{prefix + "dbt", release.ManifestKindDbt},
		{prefix + "py-b", release.ManifestKindPython},
		{prefix + "ontology", release.ManifestKindOntology},
		{prefix + "py-a", release.ManifestKindPython},
	}
	t.Cleanup(func() {
		_, err := db.Exec(`DELETE FROM production_pointers WHERE project_name LIKE $1`, prefix+"%")
		require.NoError(t, err)
	})
	for _, r := range rows {
		require.NoError(t, repo.Upsert(ctx, release.NewProductionPointer(r.name, "rel-1", "s3://b/"+r.name+"/manifest.json", release.Image{Tag: "img:1"}, r.kind, now)))
	}

	// named keeps the projects this test wrote, in the order the repository
	// returned them: another test's leftover row of the kind cannot fail it.
	named := func(names []string) []string {
		out := []string{}
		for _, n := range names {
			if strings.HasPrefix(n, prefix) {
				out = append(out, n)
			}
		}
		return out
	}

	python, err := repo.ProjectsWithKind(ctx, release.ManifestKindPython)
	require.NoError(t, err)
	assert.Equal(t, []string{prefix + "py-a", prefix + "py-b", prefix + "py-c"}, named(python))

	ontology, err := repo.ProjectsWithKind(ctx, release.ManifestKindOntology)
	require.NoError(t, err)
	assert.Equal(t, []string{prefix + "ontology"}, named(ontology))

	// A kind that no row of this test holds yields an empty list, not an error.
	_, err = db.Exec(`DELETE FROM production_pointers WHERE project_name LIKE $1 AND manifest_kind = 'python'`, prefix+"%")
	require.NoError(t, err)
	python, err = repo.ProjectsWithKind(ctx, release.ManifestKindPython)
	require.NoError(t, err)
	assert.Empty(t, named(python))
}
