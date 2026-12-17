//go:build integration

package s3

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// sealedMinIO is the stack's MinIO, bare and behind the sealed store
// execution-controller reads and writes the tenants' files through.
func sealedMinIO(t *testing.T) (*sealed.Store, *objectstore.Client) {
	t.Helper()
	minio := objectstoretest.MinIO(t)
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	require.NoError(t, err)
	return sealed.NewStore(minio, keys), minio
}

// assertStoredSealed checks the object at key in MinIO: in the tenant's
// folder, a sealed object, none of whose bytes show plain, that reads back
// through the sealed store as plain.
func assertStoredSealed(t *testing.T, minio *objectstore.Client, store *sealed.Store, key, tenant string, plain []byte) {
	t.Helper()
	assert.True(t, strings.HasPrefix(key, "tenants/"+tenant+"/"), "%s sits in tenant %s's folder", key, tenant)
	raw, err := minio.Get(context.Background(), objectstore.Ref{Key: key}, 1<<24)
	require.NoError(t, err, key)
	assert.Equal(t, "CSO1", string(raw[:4]), "%s is stored sealed", key)
	assert.False(t, bytes.Contains(raw, plain), "%s: the stored bytes are not the plaintext", key)
	got, err := store.Get(context.Background(), objectstore.Ref{Key: key}, 1<<24)
	require.NoError(t, err, key)
	assert.Equal(t, plain, got, "%s reads back as written", key)
}

// A failed attempt's log copy and its run result are stored in the tenant's
// folder, sealed, and read back as written.
func TestTheLogAndRunResultOfAnAttemptAreStoredSealedInItsTenantsFolder(t *testing.T) {
	store, minio := sealedMinIO(t)
	d := model.NewDeployment(command.DeployTask{TenantID: "acme", TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1"}, nil, time.Now())
	log := "Running with dbt=1.9.4\nDatabase Error in model fct_orders: relation analytics.orders does not exist\n"
	result := `{"status":"error","message":"relation analytics.orders does not exist"}`

	uploader := NewLogUploader(store)
	require.NoError(t, uploader.UploadLog(context.Background(), model.LogKey(d), log))
	require.NoError(t, uploader.UploadLog(context.Background(), model.RunResultsKey(d), result))

	assertStoredSealed(t, minio, store, model.LogKey(d), "acme", []byte(log))
	assertStoredSealed(t, minio, store, model.RunResultsKey(d), "acme", []byte(result))
}

// Each file the worker stages out is stored in its tenant's folder, sealed: a
// file streamed in and each member of an archive kept in a folder. Its
// version tells the plaintext size, and it opens as its plaintext.
func TestTheWorkersFilesAreStoredSealedInTheirTenantsFolder(t *testing.T) {
	store, minio := sealedMinIO(t)
	files := NewFileStore(store)
	ctx := context.Background()
	release := "rel-" + uuid.NewString()[:8]
	manifestKey := tenantfiles.ProjectKey("acme", "sales/"+release+"/manifest.json")
	manifest := []byte(`{"nodes": {"model.sales.fct_orders": {"compiled_code": "select * from analytics.orders"}}}` + strings.Repeat(" ", 200_000))

	require.NoError(t, files.Write(ctx, "s3://"+objectstoretest.MinIOBucket+"/"+manifestKey, bytes.NewReader(manifest), "stamp-1"))
	assertStoredSealed(t, minio, store, manifestKey, "acme", manifest)
	_, size, stamp, err := files.Version(ctx, "s3://"+objectstoretest.MinIOBucket+"/"+manifestKey)
	require.NoError(t, err)
	assert.Equal(t, int64(len(manifest)), size, "the version tells the file's own size, which Fetch announces")
	assert.Equal(t, "stamp-1", stamp)
	body, err := files.Open(ctx, "s3://"+objectstoretest.MinIOBucket+"/"+manifestKey)
	require.NoError(t, err)
	got, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	assert.Equal(t, manifest, got)

	folder := tenantfiles.ProjectKey("acme", "sales/"+release+"/compiled/")
	member := []byte("select order_id, sum(amount) from analytics.orders group by 1")
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "model.sales.fct_orders.sql", Mode: 0o644, Size: int64(len(member)), Typeflag: tar.TypeReg}))
	_, err = tw.Write(member)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	stored, err := files.WriteFolder(ctx, "acme", "s3://"+objectstoretest.MinIOBucket+"/"+folder, &archive, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, stored)
	assertStoredSealed(t, minio, store, folder+"model.sales.fct_orders.sql", "acme", member)
}
