package fakes

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
)

// FakeWorkerCheckRequests is the workers' leases and their check requests in
// memory. Its real counterpart is the Postgres repository
// (adapters/postgres), which keeps the same contract
// (portstest.RunWorkerCheckRequestsContract).
type FakeWorkerCheckRequests struct {
	mu      sync.Mutex
	leases  map[workerconn.Identity]*fakeLease
	pending map[workerconn.Identity]bool
}

type fakeLease struct {
	holder  string
	epoch   uint64
	removed bool
}

var (
	_ ports.WorkerCheckRequests = (*FakeWorkerCheckRequests)(nil)
	_ portstest.CheckRequests   = (*FakeWorkerCheckRequests)(nil)
)

// NewFakeWorkerCheckRequests returns requests with no worker.
func NewFakeWorkerCheckRequests() *FakeWorkerCheckRequests {
	return &FakeWorkerCheckRequests{leases: map[workerconn.Identity]*fakeLease{}, pending: map[workerconn.Identity]bool{}}
}

// Request implements ports.WorkerCheckRequests.
func (f *FakeWorkerCheckRequests) Request(_ context.Context, id workerconn.Identity) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if l, ok := f.leases[id]; !ok || l.removed {
		return fmt.Errorf("ask worker %s/%s to run its checks: %w", id.TenantID, id.WorkerID, ports.ErrWorkerUnknown)
	}
	f.pending[id] = true
	return nil
}

// TakeRequests implements ports.WorkerCheckRequests.
func (f *FakeWorkerCheckRequests) TakeRequests(_ context.Context, instance string, held []workerconn.Lease) ([]workerconn.Identity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []workerconn.Identity
	for _, h := range held {
		l, ok := f.leases[h.Identity]
		if !ok || l.holder != instance || l.epoch != h.Epoch || !f.pending[h.Identity] {
			continue
		}
		delete(f.pending, h.Identity)
		out = append(out, h.Identity)
	}
	return out, nil
}

// Connect implements portstest.CheckRequests.
func (f *FakeWorkerCheckRequests) Connect(_ *testing.T, instance string, id workerconn.Identity) workerconn.Lease {
	f.mu.Lock()
	defer f.mu.Unlock()
	l, ok := f.leases[id]
	if !ok {
		l = &fakeLease{}
		f.leases[id] = l
	}
	l.holder, l.epoch = instance, l.epoch+1
	return workerconn.Lease{Identity: id, Epoch: l.epoch}
}

// Disconnect implements portstest.CheckRequests.
func (f *FakeWorkerCheckRequests) Disconnect(_ *testing.T, instance string, lease workerconn.Lease) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if l, ok := f.leases[lease.Identity]; ok && l.holder == instance && l.epoch == lease.Epoch {
		l.holder = ""
	}
}

// Remove implements portstest.CheckRequests.
func (f *FakeWorkerCheckRequests) Remove(_ *testing.T, id workerconn.Identity) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if l, ok := f.leases[id]; ok {
		l.removed = true
	}
}
