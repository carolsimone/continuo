package logbucket_test

import (
	"context"
	"errors"
	"testing"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/worker/adapters/logbucket"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The bucket over the object store's memory fake, which keeps the object
// store client's contract, keeps the contract of ports.LogBucket.
func TestTheBucketKeepsTheContract(t *testing.T) {
	logbuckettest.RunContract(t, func(*testing.T) ports.LogBucket {
		return logbucket.New(objectstoretest.NewMemory("continuo"), "acme-logs", "continuo/logs")
	})
}

// A log lies under the worker's prefix, in the worker's bucket.
func TestALogLiesUnderThePrefix(t *testing.T) {
	store := objectstoretest.NewMemory("continuo")
	b := logbucket.New(store, "acme-logs", "/continuo/logs/")
	assert.Equal(t, "s3://acme-logs/continuo/logs/job-1/a-1/dbt-job.log", b.Location("job-1/a-1/dbt-job.log"))
	up, err := b.OpenUpload(context.Background(), "job-1/a-1/dbt-job.log")
	require.NoError(t, err)
	_, err = up.Write([]byte("done"))
	require.NoError(t, err)
	require.NoError(t, up.Close())
	got, err := store.Get(context.Background(), objectstore.Ref{Bucket: "acme-logs", Key: "continuo/logs/job-1/a-1/dbt-job.log"}, 100)
	require.NoError(t, err)
	assert.Equal(t, "done", string(got))
}

// The check writes its small object and deletes it, and names the bucket and
// the step that failed.
func TestTheCheckNamesTheBucketAndTheStepThatFailed(t *testing.T) {
	check := objectstore.Ref{Bucket: "acme-logs", Key: "continuo/.continuo-check"}

	store := objectstoretest.NewMemory("continuo")
	require.NoError(t, logbucket.New(store, "acme-logs", "continuo").Check(context.Background()))
	_, err := store.Get(context.Background(), check, 100)
	assert.ErrorIs(t, err, objectstore.ErrNotFound, "the check leaves no object behind")

	store = objectstoretest.NewMemory("continuo")
	store.FailPut(check, errors.New("AccessDenied"))
	err = logbucket.New(store, "acme-logs", "continuo").Check(context.Background())
	assert.EqualError(t, err, "cannot write to s3://acme-logs/continuo/: AccessDenied")

	store = objectstoretest.NewMemory("continuo")
	store.FailDelete(check, errors.New("AccessDenied"))
	err = logbucket.New(store, "acme-logs", "continuo").Check(context.Background())
	assert.EqualError(t, err, "cannot delete from s3://acme-logs/continuo/: AccessDenied")
}
