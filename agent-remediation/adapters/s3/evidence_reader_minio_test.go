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

	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// Through the sealed store agent-remediation reads with, from the stack's
// MinIO: a failed log stored sealed in its tenant's folder reads as its text,
// one of agent-remediation's own artifacts, kept plain outside the tenants'
// sealed folders, reads as it is, and one at a sealed key that does not open
// is not found for good.
func TestTheEvidenceReaderReadsASealedFailedLogAndAPlainArtifact(t *testing.T) {
	minio := objectstoretest.MinIO(t)
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	require.NoError(t, err)
	store := sealed.NewStore(minio, keys)
	ctx := context.Background()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	id := hex.EncodeToString(b)
	uri := func(key string) string { return "s3://" + objectstoretest.MinIOBucket + "/" + key }

	logKey := tenantfiles.Key("acme", "logs/task-executions/sales/analytics/fct_orders/"+id+".log")
	log := "Database Error in model fct_orders: column amount does not exist"
	require.NoError(t, store.Put(ctx, objectstore.Ref{Key: logKey}, []byte(log), "text/plain"))
	got, err := NewEvidenceReader(store).Fetch(ctx, uri(logKey))
	require.NoError(t, err)
	assert.Equal(t, log, got)

	artifactKey := "remediation/" + id + "/model.sales.fct_orders.sql"
	sql := "select order_id, sum(amount_cents) from analytics.orders group by 1"
	require.NoError(t, store.Put(ctx, objectstore.Ref{Key: artifactKey}, []byte(sql), "text/plain"))
	raw, err := minio.Get(ctx, objectstore.Ref{Key: artifactKey}, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, sql, string(raw), "an artifact outside the sealed folders is kept as it is")
	got, err = NewEvidenceReader(store).Fetch(ctx, uri(artifactKey))
	require.NoError(t, err)
	assert.Equal(t, sql, got)

	plain := logKey + ".plain"
	require.NoError(t, minio.Put(ctx, objectstore.Ref{Key: plain}, []byte(log), "text/plain"))
	_, err = NewEvidenceReader(store).Fetch(ctx, uri(plain))
	assert.ErrorIs(t, err, ports.ErrNotFound)

	_, err = NewEvidenceReader(store).Fetch(ctx, uri("tenants//logs/task-executions/x.log"))
	assert.ErrorIs(t, err, ports.ErrNotFound, "a key in the tenants' folder that names no tenant is no evidence")
}
