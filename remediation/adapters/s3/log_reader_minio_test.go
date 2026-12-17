//go:build integration

package s3

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
	"github.com/carolsimone/continuo/remediation/service/ports"
)

// A failed log execution-controller stored sealed in its tenant's folder is
// read as its text, through the sealed store remediation reads with, from
// the stack's MinIO. One at a sealed key that does not open, such as a log
// stored there in plain text, or a key in the tenants' folder that names no
// tenant, is unavailable for good, so it is classified without its log
// instead of being read again and again.
func TestTheLogReaderReadsASealedFailedLogAsItsText(t *testing.T) {
	minio := objectstoretest.MinIO(t)
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	require.NoError(t, err)
	store := sealed.NewStore(minio, keys)
	ctx := context.Background()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	key := tenantfiles.Key("acme", "logs/task-executions/sales/analytics/fct_orders/"+hex.EncodeToString(b)+".log")
	log := "Database Error in model fct_orders: relation analytics.orders does not exist"
	require.NoError(t, store.Put(ctx, objectstore.Ref{Key: key}, []byte(log), "text/plain"))
	raw, err := minio.Get(ctx, objectstore.Ref{Key: key}, 1<<20)
	require.NoError(t, err)
	require.NotContains(t, string(raw), log, "the log is stored sealed")

	got, err := NewLogReader(store).Fetch(ctx, "s3://"+objectstoretest.MinIOBucket+"/"+key)
	require.NoError(t, err)
	assert.Equal(t, log, got)

	plain := key + ".plain"
	require.NoError(t, minio.Put(ctx, objectstore.Ref{Key: plain}, []byte(log), "text/plain"))
	_, err = NewLogReader(store).Fetch(ctx, "s3://"+objectstoretest.MinIOBucket+"/"+plain)
	assert.ErrorIs(t, err, ports.ErrLogNotFound)

	_, err = NewLogReader(store).Fetch(ctx, "s3://"+objectstoretest.MinIOBucket+"/tenants//logs/task-executions/x.log")
	assert.ErrorIs(t, err, ports.ErrLogNotFound, "a key in the tenants' folder that names no tenant is no log")
}
