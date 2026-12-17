package s3

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

func putObject(t *testing.T, mem *objectstoretest.Memory, uri string) {
	t.Helper()
	ref, err := objectstore.ParseRef(uri)
	require.NoError(t, err)
	require.NoError(t, mem.Put(context.Background(), ref, []byte("{}"), "application/json"))
}

func listed(t *testing.T, mem *objectstoretest.Memory, prefix string) []string {
	t.Helper()
	objects, err := mem.List(context.Background(), prefix)
	require.NoError(t, err)
	keys := make([]string, 0, len(objects))
	for _, o := range objects {
		keys = append(keys, o.Key)
	}
	return keys
}

// A release check's teardown deletes every seed check file of the release,
// whatever its project, and no file of another release, one whose id starts
// with the same characters or another tenant's of the same id included.
func TestSeedCheckFiles_DeleteReleaseRemovesThatReleasesCopiesAlone(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	for _, uri := range []string{
		"s3://" + defaultBucket + "/tenants/acme/seed-checks/rel-1/core/seed.core.fx.json",
		"s3://" + defaultBucket + "/tenants/acme/seed-checks/rel-1/finance/seed.finance.rates.json",
		"s3://" + defaultBucket + "/tenants/acme/seed-checks/rel-10/core/seed.core.fx.json",
		"s3://" + defaultBucket + "/tenants/globex/seed-checks/rel-1/core/seed.core.fx.json",
		"s3://" + defaultBucket + "/tenants/acme/projects/core/rel-1/manifest.json",
	} {
		putObject(t, mem, uri)
	}

	require.NoError(t, NewSeedCheckFiles(mem).DeleteRelease(context.Background(), model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-1"}))

	assert.Empty(t, listed(t, mem, "tenants/acme/seed-checks/rel-1/"))
	assert.Equal(t, []string{"tenants/acme/seed-checks/rel-10/core/seed.core.fx.json"}, listed(t, mem, "tenants/acme/seed-checks/"))
	assert.Equal(t, []string{"tenants/globex/seed-checks/rel-1/core/seed.core.fx.json"}, listed(t, mem, "tenants/globex/"),
		"another tenant's release of the same id keeps its files")
	assert.Equal(t, []string{"tenants/acme/projects/core/rel-1/manifest.json"}, listed(t, mem, "tenants/acme/projects/"))
}

func TestSeedCheckFiles_DeleteReleaseReturnsTheStoresFailure(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	outage := errors.New("store down")
	mem.FailDeletePrefix("tenants/acme/seed-checks/rel-1/", outage)

	err := NewSeedCheckFiles(mem).DeleteRelease(context.Background(), model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-1"})

	require.ErrorIs(t, err, outage)
}
