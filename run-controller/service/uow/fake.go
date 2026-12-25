package uow

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/messageprocessing"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	repository "github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	ports "github.com/carolsimone/continuo/run-controller/service/ports"
)

// FakeUnitOfWork is an in-memory UnitOfWork for handler unit tests.
//
// The aggregate-level accessors (Run, Outbox, TaskCollection, Clock) default
// to nil and can be set via the corresponding setter methods.
// Clock() falls back to ports.SystemClock{} when no override is provided.
type FakeUnitOfWork struct {
	MessageProcessing messageprocessing.Repository

	BeginCalled    int
	CommitCalled   int
	RollbackCalled int

	inTx bool
	// afterCommit holds the functions AfterCommit registered in the current
	// transaction.
	afterCommit []func()

	runRepo   repository.RunRepository
	outboxPub ports.OutboxPublisher
	taskColl  run.TaskCollection
	clock     ports.Clock

	// TopologyRepo backs Topology(); set it to observe topology writes in
	// handler tests.
	TopologyRepo repository.TopologyRepository

	// MaterializationRepo backs Materializations().
	MaterializationRepo repository.MaterializationRepository

	// ViewOutageRepo backs ViewOutages().
	ViewOutageRepo repository.ViewOutageRepository

	// Graph backs TaskGraph(); GraphTenant records the tenant it was last
	// asked for.
	Graph       run.TaskGraph
	GraphTenant string

	// TaskCollectionTenants records the tenant of every TaskCollection call,
	// in call order.
	TaskCollectionTenants []string

	// AttemptRepo backs Attempts().
	AttemptRepo repository.AttemptRepository

	// LeaseRepo backs Leases().
	LeaseRepo repository.LeaseRepository

	// CommandRequestRepo backs CommandRequests().
	CommandRequestRepo repository.CommandRequestRepository

	// ScheduleRepo backs Schedules().
	ScheduleRepo repository.ScheduleRepository

	// LiveModels backs LiveScheduleModels().
	LiveModels repository.LiveScheduleModels

	// FailureTextRepo backs FailureTexts().
	FailureTextRepo repository.FailureTextRepository

	// QueryListRepo backs QueryLists().
	QueryListRepo repository.QueryListRepository
}

func (f *FakeUnitOfWork) MessageProcessingRepo() messageprocessing.Repository {
	return f.MessageProcessing
}
func (f *FakeUnitOfWork) Begin(_ context.Context) error {
	if f.inTx {
		return errors.New("transaction already in progress")
	}
	f.inTx = true
	f.afterCommit = nil
	f.BeginCalled++
	return nil
}

// Commit ends the transaction and runs the functions AfterCommit registered
// in it, in registration order.
func (f *FakeUnitOfWork) Commit() error {
	if !f.inTx {
		return errors.New("no transaction in progress")
	}
	f.inTx = false
	f.CommitCalled++
	hooks := f.afterCommit
	f.afterCommit = nil
	for _, fn := range hooks {
		fn()
	}
	return nil
}

// InTransaction reports whether a transaction is open: Begin was called and
// neither Commit nor Rollback since.
func (f *FakeUnitOfWork) InTransaction() bool { return f.inTx }

// AfterCommit registers fn to run at the next Commit; Begin and Rollback
// discard it.
func (f *FakeUnitOfWork) AfterCommit(fn func()) { f.afterCommit = append(f.afterCommit, fn) }

func (f *FakeUnitOfWork) Rollback() error {
	if !f.inTx {
		return nil
	}
	f.inTx = false
	f.afterCommit = nil
	f.RollbackCalled++
	return nil
}

// Aggregate-level accessors. Return whatever was set via the setter methods.

func (f *FakeUnitOfWork) Run() repository.RunRepository { return f.runRepo }
func (f *FakeUnitOfWork) Outbox() ports.OutboxPublisher { return f.outboxPub }
func (f *FakeUnitOfWork) TaskCollection(tenantID string) run.TaskCollection {
	f.TaskCollectionTenants = append(f.TaskCollectionTenants, tenantID)
	return f.taskColl
}

// Topology returns the repository.TopologyRepository set via the TopologyRepo field.
func (f *FakeUnitOfWork) Topology() repository.TopologyRepository { return f.TopologyRepo }

// Materializations returns the repository.MaterializationRepository set via
// the MaterializationRepo field.
func (f *FakeUnitOfWork) Materializations() repository.MaterializationRepository {
	return f.MaterializationRepo
}

// ViewOutages returns the repository.ViewOutageRepository set via the
// ViewOutageRepo field.
func (f *FakeUnitOfWork) ViewOutages() repository.ViewOutageRepository { return f.ViewOutageRepo }

// TaskGraph returns the run.TaskGraph set via the Graph field and records
// tenantID.
func (f *FakeUnitOfWork) TaskGraph(tenantID string) run.TaskGraph {
	f.GraphTenant = tenantID
	return f.Graph
}

// Attempts returns the repository.AttemptRepository set via the AttemptRepo
// field.
func (f *FakeUnitOfWork) Attempts() repository.AttemptRepository { return f.AttemptRepo }

// Leases returns the repository.LeaseRepository set via the LeaseRepo field.
func (f *FakeUnitOfWork) Leases() repository.LeaseRepository { return f.LeaseRepo }

// CommandRequests returns the repository.CommandRequestRepository set via the
// CommandRequestRepo field.
func (f *FakeUnitOfWork) CommandRequests() repository.CommandRequestRepository {
	return f.CommandRequestRepo
}

// Schedules returns the repository.ScheduleRepository set via the ScheduleRepo
// field.
func (f *FakeUnitOfWork) Schedules() repository.ScheduleRepository { return f.ScheduleRepo }

// LiveScheduleModels returns the repository.LiveScheduleModels set via the
// LiveModels field.
func (f *FakeUnitOfWork) LiveScheduleModels() repository.LiveScheduleModels { return f.LiveModels }

// FailureTexts returns the repository.FailureTextRepository set via the
// FailureTextRepo field.
func (f *FakeUnitOfWork) FailureTexts() repository.FailureTextRepository { return f.FailureTextRepo }

// QueryLists returns the repository.QueryListRepository set via the
// QueryListRepo field.
func (f *FakeUnitOfWork) QueryLists() repository.QueryListRepository { return f.QueryListRepo }

// Clock returns the configured clock, falling back to ports.SystemClock{} when
// no override has been set.
func (f *FakeUnitOfWork) Clock() ports.Clock {
	if f.clock == nil {
		return ports.SystemClock{}
	}
	return f.clock
}

// Setters allow individual tests to inject only the aggregate-level fakes they need.
func (f *FakeUnitOfWork) SetRunRepo(r repository.RunRepository)      { f.runRepo = r }
func (f *FakeUnitOfWork) SetOutboxPublisher(p ports.OutboxPublisher) { f.outboxPub = p }
func (f *FakeUnitOfWork) SetTaskCollection(tc run.TaskCollection)    { f.taskColl = tc }
func (f *FakeUnitOfWork) SetClock(c ports.Clock)                     { f.clock = c }

// Compile-time interface assertion.
var _ UnitOfWork = (*FakeUnitOfWork)(nil)

// ErrNotFaked is returned by a fake method the test did not set up.
var ErrNotFaked = errors.New("uow fake: method not faked")

// LiveReleaseOnly is a repository.TopologyRepository that answers only
// LivePointer, with Live, and LockTopology, which it grants at once. Handler
// tests that create runs use it.
type LiveReleaseOnly struct{ Live topology.Pointer }

var _ repository.TopologyRepository = (*LiveReleaseOnly)(nil)

func (f *LiveReleaseOnly) LivePointer(context.Context, string) (topology.Pointer, error) {
	return f.Live, nil
}
func (f *LiveReleaseOnly) LivePointers(context.Context) ([]topology.Pointer, error) {
	return nil, ErrNotFaked
}
func (f *LiveReleaseOnly) LockTopology(context.Context) error { return nil }
func (f *LiveReleaseOnly) SaveRelease(context.Context, topology.Release) (bool, error) {
	return false, ErrNotFaked
}
func (f *LiveReleaseOnly) SetLivePointer(context.Context, string, topology.Pointer, time.Time) error {
	return ErrNotFaked
}
func (f *LiveReleaseOnly) ReleaseNodes(context.Context, string, string, string) ([]topology.Node, error) {
	return nil, ErrNotFaked
}
func (f *LiveReleaseOnly) ScheduleGraph(context.Context, string, string, string) (topology.Graph, error) {
	return topology.Graph{}, ErrNotFaked
}
func (f *LiveReleaseOnly) Graph(context.Context, string, string, []topology.NodeKey) (topology.Graph, error) {
	return topology.Graph{}, ErrNotFaked
}
func (f *LiveReleaseOnly) ViewClosure(context.Context, string, string, []topology.NodeKey) (topology.Graph, error) {
	return topology.Graph{}, ErrNotFaked
}
func (f *LiveReleaseOnly) NodesBelow(context.Context, string, string, []topology.NodeKey) ([]topology.NodeKey, error) {
	return nil, ErrNotFaked
}
func (f *LiveReleaseOnly) IsBootstrapRelease(context.Context, string, string) (bool, error) {
	return false, ErrNotFaked
}

func (f *LiveReleaseOnly) NodeHashes(context.Context, string, string, topology.NodeKey) (topology.NodeHashes, bool, error) {
	return topology.NodeHashes{}, false, ErrNotFaked
}
func (f *LiveReleaseOnly) PruneReleases(context.Context, time.Time) (int64, error) {
	return 0, ErrNotFaked
}

// FakeLiveScheduleModels is an in-memory repository.LiveScheduleModels. Counts
// holds, per tenant, how many models of the tenant's live release carry each
// schedule name; a tenant or name it does not hold has none, and the empty
// name, which is no schedule's, counts none, as in the Postgres adapter
// (repositorytest.RunLiveScheduleModelsContract holds both to that). With Err
// set, every read fails with it.
type FakeLiveScheduleModels struct {
	Counts map[string]map[string]int
	Err    error
}

var _ repository.LiveScheduleModels = (*FakeLiveScheduleModels)(nil)

// CountByScheduleName returns a copy of the tenant's counts, leaving out the
// empty name and a name set to 0.
func (f *FakeLiveScheduleModels) CountByScheduleName(_ context.Context, tenantID string) (map[string]int, error) {
	if f.Err != nil {
		return nil, f.Err
	}
	out := map[string]int{}
	for name, n := range f.Counts[tenantID] {
		if name != "" && n > 0 {
			out[name] = n
		}
	}
	return out, nil
}

// CountOf returns the tenant's count of scheduleName; the empty name counts 0.
func (f *FakeLiveScheduleModels) CountOf(_ context.Context, tenantID, scheduleName string) (int, error) {
	if f.Err != nil {
		return 0, f.Err
	}
	if scheduleName == "" {
		return 0, nil
	}
	return f.Counts[tenantID][scheduleName], nil
}

// StoredAttemptText is an attempt as FakeFailureTexts holds it: the tenant
// and run it belongs to, its status and its failure text.
type StoredAttemptText struct {
	TenantID string
	RunID    uuid.UUID
	Ref      failuretext.AttemptRef
	Status   run.AttemptStatus
	// Message, LogKey and RunResultsURI are the attempt's failure message and
	// the addresses of its log and its result block; empty when it holds none.
	Message       string
	LogKey        string
	RunResultsURI string
}

// holdsFailureText reports whether any of the attempt's three parts is set.
func (a *StoredAttemptText) holdsFailureText() bool {
	return a.Message != "" || a.LogKey != "" || a.RunResultsURI != ""
}

// erase empties the attempt's three parts.
func (a *StoredAttemptText) erase() { a.Message, a.LogKey, a.RunResultsURI = "", "", "" }

type fakeRunKey struct {
	tenantID string
	runID    uuid.UUID
}

type fakeRun struct {
	status    run.RunStatus
	createdAt time.Time
}

type fakeAttemptKey struct {
	tenantID string
	ref      failuretext.AttemptRef
}

// errFakeEraseOutsideTransaction refuses a write made with no transaction
// open, as the Postgres adapter does.
var errFakeEraseOutsideTransaction = errors.New("uow fake: erasing failure text needs a transaction")

// FakeFailureTexts is an in-memory repository.FailureTextRepository that
// follows the Postgres adapter's contract
// (repositorytest.RunFailureTextContract holds both to it). Its writes need
// an open transaction, as reported by the function it is built with. It
// holds no lock beyond its own mutex, so it does not wait for another
// transaction as the adapter does. With FailWith set, every call fails with
// it; with FailWritesWith set, only the calls that erase do, as a database
// that stops answering once a failed-log erasure has begun.
type FakeFailureTexts struct {
	inTx func() bool

	mu       sync.Mutex
	runs     map[fakeRunKey]fakeRun
	attempts map[fakeAttemptKey]*StoredAttemptText

	FailWith       error
	FailWritesWith error
}

var _ repository.FailureTextRepository = (*FakeFailureTexts)(nil)

// NewFakeFailureTexts returns an empty fake whose writes succeed while inTx
// reports true.
func NewFakeFailureTexts(inTx func() bool) *FakeFailureTexts {
	return &FakeFailureTexts{
		inTx:     inTx,
		runs:     map[fakeRunKey]fakeRun{},
		attempts: map[fakeAttemptKey]*StoredAttemptText{},
	}
}

// PutRun stores the tenant's run with status, created at createdAt.
func (f *FakeFailureTexts) PutRun(tenantID string, runID uuid.UUID, status run.RunStatus, createdAt time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[fakeRunKey{tenantID, runID}] = fakeRun{status: status, createdAt: createdAt}
}

// PutAttempt stores a, replacing the tenant's attempt of the same reference.
func (f *FakeFailureTexts) PutAttempt(a StoredAttemptText) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts[fakeAttemptKey{a.TenantID, a.Ref}] = &a
}

// Attempt returns a copy of the tenant's attempt ref, and whether the fake
// holds it.
func (f *FakeFailureTexts) Attempt(tenantID string, ref failuretext.AttemptRef) (StoredAttemptText, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.attempts[fakeAttemptKey{tenantID, ref}]
	if !ok {
		return StoredAttemptText{}, false
	}
	return *a, true
}

// UnendedRuns returns up to limit of the tenant's active runs, oldest first
// and by run id among runs created at the same time.
func (f *FakeFailureTexts) UnendedRuns(_ context.Context, tenantID string, limit int) ([]uuid.UUID, error) {
	if f.FailWith != nil {
		return nil, f.FailWith
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	type entry struct {
		id uuid.UUID
		at time.Time
	}
	var open []entry
	for k, r := range f.runs {
		if k.tenantID == tenantID && r.status.IsActive() {
			open = append(open, entry{k.runID, r.createdAt})
		}
	}
	slices.SortFunc(open, func(a, b entry) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return bytes.Compare(a.id[:], b.id[:])
	})
	ids := make([]uuid.UUID, 0, min(limit, len(open)))
	for _, e := range open[:min(limit, len(open))] {
		ids = append(ids, e.id)
	}
	return ids, nil
}

// tenantAttempts returns the tenant's attempts ordered by reference; the
// caller holds the mutex.
func (f *FakeFailureTexts) tenantAttempts(tenantID string) []*StoredAttemptText {
	var out []*StoredAttemptText
	for k, a := range f.attempts {
		if k.tenantID == tenantID {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b *StoredAttemptText) int { return a.Ref.Compare(b.Ref) })
	return out
}

// CountHoldingFailureText counts the tenant's attempts whose text is not
// empty.
func (f *FakeFailureTexts) CountHoldingFailureText(_ context.Context, tenantID string) (int64, error) {
	if f.FailWith != nil {
		return 0, f.FailWith
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var n int64
	for _, a := range f.tenantAttempts(tenantID) {
		if a.holdsFailureText() {
			n++
		}
	}
	return n, nil
}

// EraseTenantBatch empties the text of up to limit of the tenant's attempts
// that hold some, in reference order.
func (f *FakeFailureTexts) EraseTenantBatch(_ context.Context, tenantID string, limit int) (int64, error) {
	if err := cmp.Or(f.FailWith, f.FailWritesWith); err != nil {
		return 0, err
	}
	if !f.inTx() {
		return 0, errFakeEraseOutsideTransaction
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var n int64
	for _, a := range f.tenantAttempts(tenantID) {
		if n == int64(limit) {
			break
		}
		if a.holdsFailureText() {
			a.erase()
			n++
		}
	}
	return n, nil
}

// FindAttempts returns the tenant's attempts among refs, in reference order.
func (f *FakeFailureTexts) FindAttempts(_ context.Context, tenantID string, refs []failuretext.AttemptRef) ([]failuretext.AttemptState, error) {
	if f.FailWith != nil {
		return nil, f.FailWith
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []failuretext.AttemptState
	seen := map[failuretext.AttemptRef]bool{}
	for _, ref := range refs {
		a, ok := f.attempts[fakeAttemptKey{tenantID, ref}]
		if !ok || seen[ref] {
			continue
		}
		seen[ref] = true
		out = append(out, failuretext.AttemptState{Ref: ref, Status: a.Status, HoldsFailureText: a.holdsFailureText()})
	}
	slices.SortFunc(out, func(a, b failuretext.AttemptState) int { return a.Ref.Compare(b.Ref) })
	return out, nil
}

// EraseAttempts empties the text of the tenant's attempts among refs and
// counts those that held some.
func (f *FakeFailureTexts) EraseAttempts(_ context.Context, tenantID string, refs []failuretext.AttemptRef) (int64, error) {
	if err := cmp.Or(f.FailWith, f.FailWritesWith); err != nil {
		return 0, err
	}
	if !f.inTx() {
		return 0, errFakeEraseOutsideTransaction
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var n int64
	for _, ref := range refs {
		a, ok := f.attempts[fakeAttemptKey{tenantID, ref}]
		if ok && a.holdsFailureText() {
			a.erase()
			n++
		}
	}
	return n, nil
}
