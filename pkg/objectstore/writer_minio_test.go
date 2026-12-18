//go:build integration

package objectstore_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

// minioRef is a key of its own under the MinIO bucket for the test, deleted
// once it ends.
func minioRef(t *testing.T, c *objectstore.Client) objectstore.Ref {
	t.Helper()
	ref := objectstore.Ref{Key: fmt.Sprintf("writer-test/%s-%d.log", t.Name(), time.Now().UnixNano())}
	t.Cleanup(func() { _ = c.Delete(context.Background(), ref) })
	return ref
}

// A writer holds for its part only what it was written, up to the part size:
// a log of 1 KB, the size one dbt model's run prints, allocates about 1 KB to
// write, not 8 MiB, and lands whole.
func TestAWriterOfASmallLogHoldsAboutItsSize(t *testing.T) {
	c := objectstoretest.MinIO(t)
	ref := minioRef(t, c)
	w, err := c.OpenWriter(context.Background(), ref, "text/plain")
	require.NoError(t, err)
	defer func() { _ = w.Abort() }()
	log := content(1 << 10)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = w.Write(log)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(16<<10), "bytes allocated to write 1 KB")

	require.NoError(t, w.Close())
	stored, err := c.Get(context.Background(), ref, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, log, stored)
}

// A log of 20 MiB written in pieces of 64 KiB lands whole, in three parts:
// two of the 8 MiB part size and the rest. S3 and MinIO name an object an
// upload completed in parts by an ETag that ends in the number of its parts.
func TestAWriterOf20MiBLandsWholeInThreeParts(t *testing.T) {
	c := objectstoretest.MinIO(t)
	ref := minioRef(t, c)
	w, err := c.OpenWriter(context.Background(), ref, "text/plain")
	require.NoError(t, err)
	defer func() { _ = w.Abort() }()
	log := content(20 << 20)
	for p := log; len(p) > 0; p = p[min(64<<10, len(p)):] {
		_, err := w.Write(p[:min(64<<10, len(p))])
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	stored, err := c.Get(context.Background(), ref, 32<<20)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(log, stored), "the object is the log")
	version, err := c.Stat(context.Background(), ref)
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(version.Version, "-3"), "an ETag of three parts: %s", version.Version)
}
