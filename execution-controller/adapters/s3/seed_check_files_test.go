package s3

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
// with the same characters included.
func TestSeedCheckFiles_DeleteReleaseRemovesThatReleasesCopiesAlone(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	for _, uri := range []string{
		"s3://" + defaultBucket + "/seed-checks/rel-1/core/seed.core.fx.json",
		"s3://" + defaultBucket + "/seed-checks/rel-1/finance/seed.finance.rates.json",
		"s3://" + defaultBucket + "/seed-checks/rel-10/core/seed.core.fx.json",
		"s3://" + defaultBucket + "/core/rel-1/manifest.json",
	} {
		putObject(t, mem, uri)
	}

	require.NoError(t, NewSeedCheckFiles(mem).DeleteRelease(context.Background(), "rel-1"))

	assert.Empty(t, listed(t, mem, "seed-checks/rel-1/"))
	assert.Equal(t, []string{"seed-checks/rel-10/core/seed.core.fx.json"}, listed(t, mem, "seed-checks/"))
	assert.Equal(t, []string{"core/rel-1/manifest.json"}, listed(t, mem, "core/"))
}

func TestSeedCheckFiles_DeleteReleaseReturnsTheStoresFailure(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	outage := errors.New("store down")
	mem.FailDeletePrefix("seed-checks/rel-1/", outage)

	err := NewSeedCheckFiles(mem).DeleteRelease(context.Background(), "rel-1")

	require.ErrorIs(t, err, outage)
}
