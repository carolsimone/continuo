package failedlogerasuretest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/domain/repository"
	"github.com/carolsimone/continuo/catalog/service/uow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Store is a repository.PrecedentFailedLogErasureRepository the suite can fill and
// read. A store holds none of the suite's tenants when the suite starts, and
// whatever the suite plants is gone when its test ends.
type Store interface {
	repository.PrecedentFailedLogErasureRepository
	// Plant stores p as tenantID's failure precedent, with its error
	// signature (p.Signature). A p with no failure line and no log address is
	// stored without them, as a stub a fix created is.
	Plant(t *testing.T, tenantID string, p casebase.FailurePrecedent)
	// Find reads tenantID's failure precedent ref names, with its failure
	// line, log address, error signature and failed-log erasure time.
	Find(t *testing.T, tenantID string, ref casebase.PrecedentRef) (casebase.FailurePrecedent, bool)
	// HoldBackupLease holds tenantID's backup lease, as a backup does, until
	// the test ends.
	HoldBackupLease(t *testing.T, tenantID string)
}

// RunPrecedentFailedLogErasureContract runs the failed-log erasure contract against the stores
// newStore returns, a new one for each case.
func RunPrecedentFailedLogErasureContract(t *testing.T, newStore func(t *testing.T) Store) {
	t.Run("a tenant's failed-log erasure empties and marks every failure precedent of the tenant and none of another's", func(t *testing.T) {
		s := newStore(t)
		f := plantFixture(t, s)

		got, err := s.EraseTenant(context.Background(), f.acme, f.firstAt, false)
		require.NoError(t, err)
		assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 2, Erased: 3}, got)

		for _, ref := range []casebase.PrecedentRef{f.orders, f.revenue, f.stub} {
			p, ok := s.Find(t, f.acme, ref)
			require.True(t, ok, "%v is kept", ref)
			assert.Empty(t, p.ErrorExcerpt, "%v loses its failure line", ref)
			assert.Empty(t, p.DBTLogURI, "%v loses its log address", ref)
			assert.True(t, p.ErasedAt.Equal(f.firstAt), "%v is marked erased at %v, got %v", ref, f.firstAt, p.ErasedAt)
		}
		p, _ := s.Find(t, f.acme, f.orders)
		assert.Equal(t, f.signature, p.Signature, "the error signature stays")
		assertWhole(t, s, f.globex, f.orders, "globex's")
	})

	t.Run("a second failed-log erasure counts nothing and keeps the first failed-log erasure's time", func(t *testing.T) {
		s := newStore(t)
		f := plantFixture(t, s)
		ctx := context.Background()
		_, err := s.EraseTenant(ctx, f.acme, f.firstAt, false)
		require.NoError(t, err)

		got, err := s.EraseTenant(ctx, f.acme, f.firstAt.Add(time.Hour), false)
		require.NoError(t, err)
		assert.Equal(t, casebase.FailedLogErasureCounts{}, got)
		got, err = s.ErasePrecedents(ctx, f.acme, []casebase.PrecedentRef{f.orders}, f.firstAt.Add(time.Hour), false)
		require.NoError(t, err)
		assert.Equal(t, casebase.FailedLogErasureCounts{}, got)
		p, _ := s.Find(t, f.acme, f.orders)
		assert.True(t, p.ErasedAt.Equal(f.firstAt), "erased at %v, got %v", f.firstAt, p.ErasedAt)
	})

	t.Run("a dry run counts what it would erase and changes nothing", func(t *testing.T) {
		s := newStore(t)
		f := plantFixture(t, s)
		ctx := context.Background()

		got, err := s.EraseTenant(ctx, f.acme, f.firstAt, true)
		require.NoError(t, err)
		assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 2, Erased: 3}, got)
		got, err = s.ErasePrecedents(ctx, f.acme, []casebase.PrecedentRef{f.orders}, f.firstAt, true)
		require.NoError(t, err)
		assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 1, Erased: 1}, got)

		assertWhole(t, s, f.acme, f.orders, "acme's")
		assertWhole(t, s, f.acme, f.revenue, "acme's")
		stub, _ := s.Find(t, f.acme, f.stub)
		assert.True(t, stub.ErasedAt.IsZero(), "the stub is not marked erased")
	})

	t.Run("a named failed-log erasure erases only the tenant's named failure precedent, once however often it is named", func(t *testing.T) {
		s := newStore(t)
		f := plantFixture(t, s)
		unknown := casebase.PrecedentRef{ReleaseID: "rel-unknown", NodeID: "analytics.nothing"}

		got, err := s.ErasePrecedents(context.Background(), f.acme,
			[]casebase.PrecedentRef{f.orders, unknown, f.orders}, f.firstAt, false)
		require.NoError(t, err)
		assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 1, Erased: 1}, got)

		p, _ := s.Find(t, f.acme, f.orders)
		assert.Empty(t, p.ErrorExcerpt)
		assert.Empty(t, p.DBTLogURI)
		assert.True(t, p.ErasedAt.Equal(f.firstAt))
		assertWhole(t, s, f.acme, f.revenue, "acme's unnamed")
		assertWhole(t, s, f.globex, f.orders, "globex's same-named")
		_, ok := s.Find(t, f.acme, unknown)
		assert.False(t, ok, "an unknown failure precedent is not created")
	})

	t.Run("a failed-log erasure erases nothing while a backup holds the tenant's lease", func(t *testing.T) {
		s := newStore(t)
		f := plantFixture(t, s)
		s.HoldBackupLease(t, f.acme)
		ctx := context.Background()

		_, err := s.EraseTenant(ctx, f.acme, f.firstAt, false)
		assert.True(t, errors.Is(err, uow.ErrWritesPaused), "got %v", err)
		_, err = s.ErasePrecedents(ctx, f.acme, []casebase.PrecedentRef{f.orders}, f.firstAt, false)
		assert.True(t, errors.Is(err, uow.ErrWritesPaused), "got %v", err)
		assertWhole(t, s, f.acme, f.orders, "acme's")
	})
}

// fixture is what plantFixture plants: acme's two failure precedents with a
// failure line and a log address and one stub, and globex's failure precedent
// of the same release and node as acme's orders.
type fixture struct {
	acme, globex          string
	orders, revenue, stub casebase.PrecedentRef
	signature             string
	firstAt               time.Time
}

const (
	excerpt = `ERROR: column "email" of row jane@example.com violates not-null`
	logURI  = "s3://continuo/tenants/x/failed-logs/rel-1/analytics.orders.log"
)

func plantFixture(t *testing.T, s Store) fixture {
	t.Helper()
	run := uuid.NewString()
	f := fixture{
		acme:      "erase-acme-" + run,
		globex:    "erase-globex-" + run,
		orders:    casebase.PrecedentRef{ReleaseID: "rel-1-" + run, NodeID: "analytics.orders"},
		revenue:   casebase.PrecedentRef{ReleaseID: "rel-1-" + run, NodeID: "analytics.revenue"},
		stub:      casebase.PrecedentRef{ReleaseID: "rel-2-" + run, NodeID: "analytics.orders"},
		signature: "sig-" + run,
		firstAt:   time.Date(2026, time.December, 16, 9, 30, 0, 0, time.UTC),
	}
	at := time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC)
	full := func(ref casebase.PrecedentRef) casebase.FailurePrecedent {
		return casebase.FailurePrecedent{
			ReleaseID: ref.ReleaseID, NodeID: ref.NodeID, Stage: "validation",
			Category: "logic", Reason: "logic:not_null", Signature: f.signature,
			ErrorExcerpt: excerpt, DBTLogURI: logURI, At: at,
		}
	}
	s.Plant(t, f.acme, full(f.orders))
	s.Plant(t, f.acme, full(f.revenue))
	s.Plant(t, f.acme, casebase.FailurePrecedent{
		ReleaseID: f.stub.ReleaseID, NodeID: f.stub.NodeID, Signature: f.signature, At: at,
	})
	s.Plant(t, f.globex, full(f.orders))
	return f
}

// assertWhole checks that tenantID's failure precedent ref still holds its
// failure line and log address and is not marked erased.
func assertWhole(t *testing.T, s Store, tenantID string, ref casebase.PrecedentRef, whose string) {
	t.Helper()
	p, ok := s.Find(t, tenantID, ref)
	require.True(t, ok, "%s %v is kept", whose, ref)
	assert.Equal(t, excerpt, p.ErrorExcerpt, "%s %v keeps its failure line", whose, ref)
	assert.Equal(t, logURI, p.DBTLogURI, "%s %v keeps its log address", whose, ref)
	assert.True(t, p.ErasedAt.IsZero(), "%s %v is not marked erased", whose, ref)
}
