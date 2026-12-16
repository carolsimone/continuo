// Package failedlogerasuretest holds an in-memory PrecedentFailedLogErasureRepository and the
// contract suite that holds it and the Neo4j adapter to the same behaviour.
package failedlogerasuretest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/service/uow"
)

// Memory is a repository.PrecedentFailedLogErasureRepository that keeps failure
// precedents in memory, by tenant and by (release, node).
type Memory struct {
	mu         sync.Mutex
	precedents map[string]map[casebase.PrecedentRef]casebase.FailurePrecedent
	paused     map[string]bool
}

var _ Store = (*Memory)(nil)

// NewMemory returns an empty Memory.
func NewMemory() *Memory {
	return &Memory{
		precedents: map[string]map[casebase.PrecedentRef]casebase.FailurePrecedent{},
		paused:     map[string]bool{},
	}
}

// Plant stores p as tenantID's failure precedent, replacing one of the same
// release and node.
func (m *Memory) Plant(_ *testing.T, tenantID string, p casebase.FailurePrecedent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.precedents[tenantID] == nil {
		m.precedents[tenantID] = map[casebase.PrecedentRef]casebase.FailurePrecedent{}
	}
	m.precedents[tenantID][casebase.PrecedentRef{ReleaseID: p.ReleaseID, NodeID: p.NodeID}] = p
}

// Find returns tenantID's failure precedent ref names, if it holds one.
func (m *Memory) Find(_ *testing.T, tenantID string, ref casebase.PrecedentRef) (casebase.FailurePrecedent, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.precedents[tenantID][ref]
	return p, ok
}

// HoldBackupLease pauses tenantID's writes, as a backup holding its lease
// does, until the test ends.
func (m *Memory) HoldBackupLease(t *testing.T, tenantID string) {
	m.mu.Lock()
	m.paused[tenantID] = true
	m.mu.Unlock()
	t.Cleanup(func() {
		m.mu.Lock()
		delete(m.paused, tenantID)
		m.mu.Unlock()
	})
}

// EraseTenant erases every failure precedent of tenantID.
func (m *Memory) EraseTenant(_ context.Context, tenantID string, erasedAt time.Time, dryRun bool) (casebase.FailedLogErasureCounts, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	refs := make([]casebase.PrecedentRef, 0, len(m.precedents[tenantID]))
	for ref := range m.precedents[tenantID] {
		refs = append(refs, ref)
	}
	return m.erase(tenantID, refs, erasedAt, dryRun)
}

// ErasePrecedents erases each failure precedent of tenantID that refs names.
func (m *Memory) ErasePrecedents(_ context.Context, tenantID string, refs []casebase.PrecedentRef, erasedAt time.Time, dryRun bool) (casebase.FailedLogErasureCounts, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.erase(tenantID, refs, erasedAt, dryRun)
}

// erase applies the failed-log erasure to the failure precedents refs names; the caller
// holds m.mu.
func (m *Memory) erase(tenantID string, refs []casebase.PrecedentRef, erasedAt time.Time, dryRun bool) (casebase.FailedLogErasureCounts, error) {
	if tenantID == "" {
		return casebase.FailedLogErasureCounts{}, fmt.Errorf("failedlogerasuretest: a failed-log erasure needs a tenant")
	}
	if m.paused[tenantID] {
		return casebase.FailedLogErasureCounts{}, fmt.Errorf("tenant %q: %w", tenantID, uow.ErrWritesPaused)
	}
	var out casebase.FailedLogErasureCounts
	seen := map[casebase.PrecedentRef]bool{}
	for _, ref := range refs {
		p, ok := m.precedents[tenantID][ref]
		if !ok || seen[ref] {
			continue
		}
		seen[ref] = true
		held := p.ErrorExcerpt != "" || p.DBTLogURI != ""
		if !held && !p.ErasedAt.IsZero() {
			continue
		}
		out.Erased++
		if held {
			out.FailureLines++
		}
		if dryRun {
			continue
		}
		p.ErrorExcerpt, p.DBTLogURI = "", ""
		if p.ErasedAt.IsZero() {
			p.ErasedAt = erasedAt
		}
		m.precedents[tenantID][ref] = p
	}
	return out, nil
}
