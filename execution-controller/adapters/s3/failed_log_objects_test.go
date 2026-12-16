package s3

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

// storedFailedLogs is the failed-log objects the contract suite drives, over
// an in-memory store, with a way to put and read back objects.
type storedFailedLogs struct {
	*FailedLogObjects
	objects *objectstoretest.Memory
}

func (s storedFailedLogs) Put(t *testing.T, address string) {
	t.Helper()
	ref, err := objectstore.ParseRef(address)
	require.NoError(t, err)
	require.NoError(t, s.objects.Put(context.Background(), ref, []byte("log"), "text/plain"))
}

func (s storedFailedLogs) Stored(t *testing.T, address string) bool {
	t.Helper()
	ref, err := objectstore.ParseRef(address)
	require.NoError(t, err)
	_, err = s.objects.Get(context.Background(), ref, 1<<20)
	if errors.Is(err, objectstore.ErrNotFound) {
		return false
	}
	require.NoError(t, err)
	return true
}

// The adapter holds the behaviour every ports.FailedLogObjects shares, over
// objectstoretest.Memory, which pkg/objectstore's contract tests hold to the
// real client, as the fake does
// (TestFakeFailedLogObjects_HoldsTheFailedLogObjectsContract).
func TestFailedLogObjects_HoldsTheFailedLogObjectsContract(t *testing.T) {
	portstest.RunFailedLogObjectsContract(t, func(*testing.T) portstest.StoredObjects {
		objects := objectstoretest.NewMemory(defaultBucket)
		return storedFailedLogs{FailedLogObjects: NewFailedLogObjects(objects), objects: objects}
	})
}

// A store that fails keeps its cause, and is no invalid address.
func TestFailedLogObjects_AStoreThatFailsKeepsItsCause(t *testing.T) {
	mem := objectstoretest.NewMemory(defaultBucket)
	down := errors.New("store down")
	mem.FailDelete(objectstore.Ref{Bucket: defaultBucket, Key: "logs/a.log"}, down)

	err := NewFailedLogObjects(mem).Delete(context.Background(), "logs/a.log")

	assert.ErrorIs(t, err, down)
	assert.NotErrorIs(t, err, ports.ErrInvalidObjectAddress)
}
