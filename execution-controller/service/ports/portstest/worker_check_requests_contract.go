package portstest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// CheckRequests is a ports.WorkerCheckRequests with the ways a test sets the
// workers' leases: Connect makes instance take the lease of worker id (the
// worker is known from then on) and returns it, Disconnect releases it, and
// Remove puts the worker on the deny list.
type CheckRequests interface {
	ports.WorkerCheckRequests
	Connect(t *testing.T, instance string, id workerconn.Identity) workerconn.Lease
	Disconnect(t *testing.T, instance string, l workerconn.Lease)
	Remove(t *testing.T, id workerconn.Identity)
}

// RunWorkerCheckRequestsContract holds the requests newRequests builds, with
// no worker, to the behaviour every ports.WorkerCheckRequests shares.
func RunWorkerCheckRequestsContract(t *testing.T, newRequests func(t *testing.T) CheckRequests) {
	t.Helper()
	ctx := context.Background()
	acme := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}
	other := workerconn.Identity{TenantID: "acme", WorkerID: "other"}

	t.Run("a request for a worker never seen, or a removed one, is refused", func(t *testing.T) {
		r := newRequests(t)
		require.ErrorIs(t, r.Request(ctx, acme), ports.ErrWorkerUnknown)
		r.Connect(t, "ec-1", acme)
		r.Remove(t, acme)
		require.ErrorIs(t, r.Request(ctx, acme), ports.ErrWorkerUnknown)
	})
	t.Run("the instance that holds the lease takes a request once", func(t *testing.T) {
		r := newRequests(t)
		lease := r.Connect(t, "ec-1", acme)
		otherLease := r.Connect(t, "ec-1", other)
		require.NoError(t, r.Request(ctx, acme))
		none, err := r.TakeRequests(ctx, "ec-2", []workerconn.Lease{lease})
		require.NoError(t, err)
		assert.Empty(t, none, "an instance that does not hold the lease takes nothing")
		got, err := r.TakeRequests(ctx, "ec-1", []workerconn.Lease{lease, otherLease})
		require.NoError(t, err)
		assert.Equal(t, []workerconn.Identity{acme}, got)
		again, err := r.TakeRequests(ctx, "ec-1", []workerconn.Lease{lease, otherLease})
		require.NoError(t, err)
		assert.Empty(t, again, "a request is taken once")
		require.NoError(t, r.Request(ctx, acme))
		later, err := r.TakeRequests(ctx, "ec-1", []workerconn.Lease{lease})
		require.NoError(t, err)
		assert.Equal(t, []workerconn.Identity{acme}, later, "a new request is taken again")
	})
	t.Run("a request made while the worker was away is taken by the next connection", func(t *testing.T) {
		r := newRequests(t)
		first := r.Connect(t, "ec-1", acme)
		r.Disconnect(t, "ec-1", first)
		require.NoError(t, r.Request(ctx, acme))
		second := r.Connect(t, "ec-2", acme)
		stale, err := r.TakeRequests(ctx, "ec-1", []workerconn.Lease{first})
		require.NoError(t, err)
		assert.Empty(t, stale, "a lease of an older epoch takes nothing")
		got, err := r.TakeRequests(ctx, "ec-2", []workerconn.Lease{second})
		require.NoError(t, err)
		assert.Equal(t, []workerconn.Identity{acme}, got)
	})
}
