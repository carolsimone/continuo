package fakes

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeFailedLogErasureStore is a ports.FailedLogErasureStore in memory: a test puts the
// deployments it holds and connects the workers. It keeps a copy of each
// deployment, so a change to a deployment it returned reaches it only
// through SaveErased. The Postgres store (postgres.FailedLogErasureStore) is held to
// the same contract (portstest.RunFailedLogErasureStoreContract).
type FakeFailedLogErasureStore struct {
	mu          sync.Mutex
	deployments map[uuid.UUID]model.Deployment
	// connected holds each tenant's workers and whether each one's lease is
	// valid.
	connected map[string]map[string]bool
}

var _ ports.FailedLogErasureStore = (*FakeFailedLogErasureStore)(nil)

// NewFakeFailedLogErasureStore returns a store holding no deployment and no worker.
func NewFakeFailedLogErasureStore() *FakeFailedLogErasureStore {
	return &FakeFailedLogErasureStore{deployments: map[uuid.UUID]model.Deployment{}, connected: map[string]map[string]bool{}}
}

// Put stores a copy of d, replacing the deployment of its id.
func (s *FakeFailedLogErasureStore) Put(_ *testing.T, d *model.Deployment) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deployments[d.ID()] = *d
}

// Connect gives worker workerID of tenantID a lease, valid when live and run
// out otherwise.
func (s *FakeFailedLogErasureStore) Connect(_ *testing.T, tenantID, workerID string, live bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.connected[tenantID] == nil {
		s.connected[tenantID] = map[string]bool{}
	}
	s.connected[tenantID][workerID] = live
}

// Get returns a copy of the deployment id; found is false when it holds
// none.
func (s *FakeFailedLogErasureStore) Get(id uuid.UUID) (*model.Deployment, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.deployments[id]
	return &d, ok
}

func (s *FakeFailedLogErasureStore) ConnectedWorkers(_ context.Context, tenantID string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for w, live := range s.connected[tenantID] {
		if live {
			out = append(out, w)
		}
	}
	slices.Sort(out)
	return out, nil
}

// matching returns copies of the deployments keep accepts, in id order.
func (s *FakeFailedLogErasureStore) matching(keep func(*model.Deployment) bool) []*model.Deployment {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.Deployment
	for _, d := range s.deployments {
		if keep(&d) {
			out = append(out, &d)
		}
	}
	slices.SortFunc(out, func(a, b *model.Deployment) int { return strings.Compare(a.ID().String(), b.ID().String()) })
	return out
}

func limited(ds []*model.Deployment, limit int) []*model.Deployment {
	if len(ds) > limit {
		return ds[:limit]
	}
	return ds
}

func (s *FakeFailedLogErasureStore) OpenOfTenant(_ context.Context, tenantID string, limit int) ([]*model.Deployment, error) {
	return limited(s.matching(func(d *model.Deployment) bool { return d.TenantID() == tenantID && !d.Ended() }), limit), nil
}

func (s *FakeFailedLogErasureStore) PageOfTenant(_ context.Context, tenantID string, after uuid.UUID, limit int) ([]*model.Deployment, error) {
	return limited(s.matching(func(d *model.Deployment) bool {
		return d.TenantID() == tenantID && d.ID().String() > after.String()
	}), limit), nil
}

func (s *FakeFailedLogErasureStore) AttemptOfTenant(_ context.Context, tenantID string, taskID uuid.UUID, attempt int) (*model.Deployment, bool, error) {
	found := s.matching(func(d *model.Deployment) bool {
		return d.Mode() == model.ModeProduction && d.TenantID() == tenantID &&
			d.Command().TaskID == taskID.String() && d.Command().Attempt == attempt
	})
	if len(found) == 0 {
		return nil, false, nil
	}
	return found[0], true, nil
}

func (s *FakeFailedLogErasureStore) LegsOfReleaseNode(_ context.Context, tenantID, releaseID, nodeID string) ([]*model.Deployment, error) {
	return s.matching(func(d *model.Deployment) bool {
		return d.Mode().IsLeg() && d.TenantID() == tenantID && d.ReleaseID() == releaseID && d.NodeID() == nodeID
	}), nil
}

// SaveErased stores d when the deployment of its id has ended; one that has
// not ended, or that it does not hold, is left as it is.
func (s *FakeFailedLogErasureStore) SaveErased(_ context.Context, d *model.Deployment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if held, ok := s.deployments[d.ID()]; ok && held.Ended() {
		s.deployments[d.ID()] = *d
	}
	return nil
}
