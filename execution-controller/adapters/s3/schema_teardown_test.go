package s3_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

// The release check's teardown (handlers.SchemaTeardownHandler) over this
// adapter and the object store fake.

// handedToNoWorker is a CandidateSchemas whose schema Jobs no worker is handed
// yet, so the teardown notifies none; the drop itself is workerjobs' and
// tested there.
type handedToNoWorker struct{}

func (handedToNoWorker) CreateSchema(context.Context, uow.UnitOfWork, string, string, string, string, model.Mode) (*workerconn.Identity, error) {
	return nil, nil
}

func (handedToNoWorker) DropSchema(context.Context, uow.UnitOfWork, string, string) (*workerconn.Identity, error) {
	return nil, nil
}

func storedSeedChecks(t *testing.T, mem *objectstoretest.Memory) []string {
	t.Helper()
	objects, err := mem.List(context.Background(), "seed-checks/")
	require.NoError(t, err)
	keys := []string{}
	for _, o := range objects {
		keys = append(keys, o.Key)
	}
	return keys
}

func seededMemory(t *testing.T) *objectstoretest.Memory {
	t.Helper()
	mem := objectstoretest.NewMemory("continuo")
	for _, uri := range []string{
		"s3://continuo/seed-checks/rel-1/core/seed.core.fx.json",
		"s3://continuo/seed-checks/rel-2/core/seed.core.fx.json",
	} {
		ref, err := objectstore.ParseRef(uri)
		require.NoError(t, err)
		require.NoError(t, mem.Put(context.Background(), ref, []byte("{}"), "application/json"))
	}
	return mem
}

// The teardown of a release check deletes its seed check files, which hold
// seed rows and live only while the check runs, and those of no other
// release.
func TestSchemaTeardown_DeletesTheReleasesSeedCheckFiles(t *testing.T) {
	mem := seededMemory(t)
	h := handlers.NewSchemaTeardownHandler(slog.New(slog.DiscardHandler), handedToNoWorker{}, nil, s3adapter.NewSeedCheckFiles(mem))

	require.NoError(t, h.Handle(context.Background(), nil, "rel-1", "_candidate_rel_1"))

	assert.Equal(t, []string{"seed-checks/rel-2/core/seed.core.fx.json"}, storedSeedChecks(t, mem))
}

// A delete the store fails is returned, so the teardown message is delivered
// again and the delete is tried again.
func TestSchemaTeardown_ADeleteThatFailsIsReturned(t *testing.T) {
	mem := seededMemory(t)
	mem.FailDeletePrefix("seed-checks/rel-1/", errors.New("store down"))
	h := handlers.NewSchemaTeardownHandler(slog.New(slog.DiscardHandler), handedToNoWorker{}, nil, s3adapter.NewSeedCheckFiles(mem))

	err := h.Handle(context.Background(), nil, "rel-1", "_candidate_rel_1")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "store down")
	assert.Len(t, storedSeedChecks(t, mem), 2)
}
