package handlers_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	messageprocessing "github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
	"github.com/carolsimone/continuo/release-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// --- fakeClock ---

type fakeClock struct{ t time.Time }

func (f *fakeClock) Now() time.Time { return f.t }

var _ ports.Clock = (*fakeClock)(nil)

// --- spyTelemetry ---

// spyTelemetry embeds NoOpTelemetry and records ReleasePromoted and
// FixFinished calls so tests can assert that ReleasePromoted is not
// called on a route that must not promote (e.g. a fix's release check stopping at
// Passed), and that a fix's terminal decision calls
// FixFinished.
type spyTelemetry struct {
	ports.NoOpTelemetry
	releasePromotedCalls int
	fixFinishedCalls     int
}

func (s *spyTelemetry) ReleasePromoted(_ context.Context, _ string, _ int) {
	s.releasePromotedCalls++
}

func (s *spyTelemetry) FixFinished(context.Context, string, string, int) {
	s.fixFinishedCalls++
}

var _ ports.Telemetry = (*spyTelemetry)(nil)

// --- stageSpy ---

// stageCall is one stage completion a stageSpy recorded.
type stageCall struct {
	stage string
	ok    bool
	took  time.Duration
}

// stageSpy embeds NoOpTelemetry and records every stage completion, so tests
// can assert each reports the check's own stage duration.
type stageSpy struct {
	ports.NoOpTelemetry
	calls []stageCall
}

func (s *stageSpy) ReleaseCompileCompleted(_ context.Context, _ string, ok bool, took time.Duration) {
	s.calls = append(s.calls, stageCall{"compiling", ok, took})
}

func (s *stageSpy) ReleaseParseCompleted(_ context.Context, _ string, ok bool, took time.Duration) {
	s.calls = append(s.calls, stageCall{"parsing", ok, took})
}

func (s *stageSpy) ReleaseSeedBuildCompleted(_ context.Context, _ string, ok bool, took time.Duration) {
	s.calls = append(s.calls, stageCall{"seed_building", ok, took})
}

func (s *stageSpy) ReleaseTableCheckCompleted(_ context.Context, _ string, ok bool, took time.Duration) {
	s.calls = append(s.calls, stageCall{"checking_tables", ok, took})
}

func (s *stageSpy) ReleaseValidationCompleted(_ context.Context, _ string, ok bool, _, _ int, took time.Duration) {
	s.calls = append(s.calls, stageCall{"validating", ok, took})
}

var _ ports.Telemetry = (*stageSpy)(nil)

// --- fakeStore ---

// fakeStore is the shared in-memory state backing every fakeUoW produced by
// the NewUoW factory. All fakeUoW instances created from the same store read
// and write through the same data, so handler tests can inspect accumulated
// state after multiple handler calls — each of which obtains its own UoW.
type fakeStore struct {
	// listChecksErr, when set, fails every CheckIDsAfter, as a database that
	// stops answering.
	listChecksErr      error
	mu                 sync.Mutex
	releases           map[string]*releasecheck.Check
	order              []string // insertion order, oldest first; drives NextQueued FIFO
	live               *release.LiveRelease
	cpUpsertCalls      int
	lastSeq            int64
	productionPointers map[string]*release.ProductionPointer
	entries            []*pkgoutbox.Entry
	maxJobSizes        map[string]toldMaxJobSize
	// racing holds checks another submission commits between a transaction's
	// Load and its Create: invisible to Load, they land in releases the
	// moment a Create for their id runs, as a concurrent winner's insert does.
	racing map[string]*releasecheck.Check
	// topologies backs Deps.Topologies: the artifacts topology-controller would
	// have written.
	topologies *fakeTopologies
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		releases:           map[string]*releasecheck.Check{},
		productionPointers: map[string]*release.ProductionPointer{},
		maxJobSizes:        map[string]toldMaxJobSize{},
		topologies:         newFakeTopologies(),
	}
}

// GetRelease returns the stored release by ID, or an error if not found.
// Convenience accessor for test assertions.
func (s *fakeStore) GetRelease(id string) (*releasecheck.Check, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.releases[id]
	if !ok {
		return nil, fmt.Errorf("release %s not found", id)
	}
	return r, nil
}

// SeedRelease installs a release directly, simulating a row already persisted
// by an earlier leg.
func (s *fakeStore) SeedRelease(r *releasecheck.Check) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.releases[r.ID()]; !exists {
		s.order = append(s.order, r.ID())
	}
	s.releases[r.ID()] = r
}

// SeedLiveRelease installs a live release directly, simulating a
// prior promotion. Used by handler tests to exercise the content_hash diff.
func (s *fakeStore) SeedLiveRelease(live *release.LiveRelease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live = live
}

// GetLiveRelease returns the stored live-release record, or a fresh one if
// none has been written yet.
func (s *fakeStore) GetLiveRelease() *release.LiveRelease {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live == nil {
		return release.NewLiveRelease()
	}
	return s.live
}

// SeedProductionPointer installs a production pointer directly so advance-queue
// tests can assert that other projects' manifest keys are picked up.
func (s *fakeStore) SeedProductionPointer(pointer *release.ProductionPointer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.productionPointers[pointer.ProjectName()] = pointer
}

// GetProductionPointer returns the production pointer written for the given project
// name, or nil if no upsert has been recorded yet. Used by handler tests to
// assert the values written by promoteToProduction.
func (s *fakeStore) GetProductionPointer(projectName string) *release.ProductionPointer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.productionPointers[projectName]
}

// LiveReleaseUpsertCalls returns how many times LiveReleaseRepo.Upsert has
// been called against this store, across every UoW instance backed by it.
// Used by tests to assert that a route which must never promote (e.g. a
// fix's release check) never touches the live release, rather than only inferring
// it from the stored value.
func (s *fakeStore) LiveReleaseUpsertCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cpUpsertCalls
}

// OutboxEntries returns a snapshot of all outbox entries written so far.
func (s *fakeStore) OutboxEntries() []*pkgoutbox.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*pkgoutbox.Entry, len(s.entries))
	copy(out, s.entries)
	return out
}

// RaceRelease makes r the check a concurrent submission commits after this
// submission's Load has found no row but before its Create.
func (s *fakeStore) RaceRelease(r *releasecheck.Check) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.racing == nil {
		s.racing = map[string]*releasecheck.Check{}
	}
	s.racing[r.ID()] = r
}

// storeTopology stores topo as releaseID's artifact and returns its reference,
// for tests that seed a check directly rather than through a handler.
func (s *fakeStore) storeTopology(releaseID string, topo release.Topology) release.TopologyRef {
	ref, err := s.topologies.Write(context.Background(), releaseID, topo)
	if err != nil {
		panic(err)
	}
	return ref
}

// --- fakeReleaseCheckRepo ---

type fakeReleaseCheckRepo struct {
	store              *fakeStore
	lastCutoff         time.Time
	lastKeepReleaseIDs []string
	deletedCount       int
}

// Get mirrors the Postgres ReleaseCheckRepository contract: a missing check yields
// (nil, nil), not an error. Handlers must nil-check the result, so the fake must
// reproduce that contract or it would mask nil-deref bugs.
func (f *fakeReleaseCheckRepo) Get(_ context.Context, id string) (*releasecheck.Check, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	return f.store.releases[id], nil
}

// Load mirrors Get: the in-memory fake has no row-level locking to simulate,
// so it returns the same result as Get.
func (f *fakeReleaseCheckRepo) Load(_ context.Context, id string) (*releasecheck.Check, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	return f.store.releases[id], nil
}

func (f *fakeReleaseCheckRepo) Save(_ context.Context, r *releasecheck.Check) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if _, exists := f.store.releases[r.ID()]; !exists {
		f.store.order = append(f.store.order, r.ID())
	}
	f.store.releases[r.ID()] = r
	return nil
}

// Create mirrors the Postgres insert-only contract: it writes r only when no
// check has its id, and reports whether it did.
func (f *fakeReleaseCheckRepo) Create(_ context.Context, r *releasecheck.Check) (bool, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if w, ok := f.store.racing[r.ID()]; ok {
		delete(f.store.racing, r.ID())
		f.store.releases[w.ID()] = w
		f.store.order = append(f.store.order, w.ID())
	}
	if _, exists := f.store.releases[r.ID()]; exists {
		return false, nil
	}
	f.store.order = append(f.store.order, r.ID())
	f.store.releases[r.ID()] = r
	return true, nil
}

// NextQueued returns the oldest check in StatusReceived, or nil.
func (f *fakeReleaseCheckRepo) NextQueued(_ context.Context) (*releasecheck.Check, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	for _, id := range f.store.order {
		if f.store.releases[id].Status() == releasecheck.StatusReceived {
			return f.store.releases[id], nil
		}
	}
	return nil, nil
}

// NextQueuedOfKind returns the oldest check of the given kind in StatusReceived, or nil.
func (f *fakeReleaseCheckRepo) NextQueuedOfKind(_ context.Context, kind releasecheck.Kind) (*releasecheck.Check, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	for _, id := range f.store.order {
		r := f.store.releases[id]
		if r.Status() == releasecheck.StatusReceived && r.Kind() == kind {
			return r, nil
		}
	}
	return nil, nil
}

// Active returns the single check in StatusCompiling, StatusParsing,
// StatusSeedBuilding, or StatusValidating, or nil. Mirrors the Postgres query
// that guards AdvanceQueue from launching a second concurrent check.
func (f *fakeReleaseCheckRepo) Active(_ context.Context) (*releasecheck.Check, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	for _, id := range f.store.order {
		s := f.store.releases[id].Status()
		if s == releasecheck.StatusCompiling || s == releasecheck.StatusParsing ||
			s == releasecheck.StatusSeedBuilding || s == releasecheck.StatusValidating {
			return f.store.releases[id], nil
		}
	}
	return nil, nil
}

// ActiveCandidateProjectsWithKind lists the projects of the candidate checks of
// the given manifest kind that have not ended, sorted and without repeats.
func (f *fakeReleaseCheckRepo) ActiveCandidateProjectsWithKind(_ context.Context, kind release.ManifestKind) ([]string, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	seen := map[string]bool{}
	names := []string{}
	for _, r := range f.store.releases {
		if r.Kind() != releasecheck.KindCandidate || r.ManifestKind() != kind || r.Status().IsTerminal() || seen[r.ChangedProject()] {
			continue
		}
		seen[r.ChangedProject()] = true
		names = append(names, r.ChangedProject())
	}
	slices.Sort(names)
	return names, nil
}

// List returns an empty page; handler unit tests do not exercise the list path.
func (f *fakeReleaseCheckRepo) List(_ context.Context, _ repository.ListFilter) ([]*releasecheck.Check, *repository.ListCursor, error) {
	return nil, nil, nil
}

// DeleteFinishedBefore records the call parameters and returns the configured
// deletedCount so handler tests can assert on retention behaviour.
func (f *fakeReleaseCheckRepo) DeleteFinishedBefore(_ context.Context, cutoff time.Time, keepReleaseIDs []string) (int, error) {
	f.lastCutoff = cutoff
	f.lastKeepReleaseIDs = keepReleaseIDs
	return f.deletedCount, nil
}

// CheckIDsAfter lists the stored ids that sort after afterID, in byte order,
// at most limit of them.
func (f *fakeReleaseCheckRepo) CheckIDsAfter(_ context.Context, afterID string, limit int) ([]string, error) {
	if f.store.listChecksErr != nil {
		return nil, f.store.listChecksErr
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	ids := []string{}
	for id := range f.store.releases {
		if id > afterID {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// FixIDsVerifying lists, in byte order, the ids of the stored fixes that
// verify releaseID.
func (f *fakeReleaseCheckRepo) FixIDsVerifying(_ context.Context, releaseID string) ([]string, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	ids := []string{}
	for id, r := range f.store.releases {
		if r.Kind() == releasecheck.KindFix && r.VerifiesReleaseID() == releaseID {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// SaveErasedFailureText replaces the stored check with one that keeps every
// stored fact but takes r's per-node results, failure detail and rejection
// payload, as the Postgres UPDATE of those three columns does.
func (f *fakeReleaseCheckRepo) SaveErasedFailureText(_ context.Context, r *releasecheck.Check) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	stored, ok := f.store.releases[r.ID()]
	if !ok {
		return fmt.Errorf("update erased failure text: no check %s", r.ID())
	}
	f.store.releases[r.ID()] = withFailureTextOf(stored, r)
	return nil
}

// withFailureTextOf rebuilds stored with the per-node results, failure detail
// and rejection payload of from.
func withFailureTextOf(stored, from *releasecheck.Check) *releasecheck.Check {
	return releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:                      stored.ID(),
		Kind:                    stored.Kind(),
		Status:                  stored.Status(),
		ImageTags:               stored.ImageTags(),
		ImageDigests:            stored.ImageDigests(),
		ChangedProject:          stored.ChangedProject(),
		ManifestKind:            stored.ManifestKind(),
		CandidateTopology:       stored.CandidateTopologyRef(),
		ValidationNodeIDs:       stored.ValidationNodeIDs(),
		MissingProductionTables: stored.MissingProductionTables(),
		PerNodeResults:          slices.Clone(from.PerNodeResults()),
		FailReason:              stored.FailReason(),
		FailDetail:              from.FailDetail(),
		FailingNodes:            stored.FailingNodes(),
		CodeBundleURI:           stored.CodeBundleURI(),
		CandidateContractBundle: stored.CandidateContractBundle(),
		ContinuoContracts:       stored.ContinuoContracts(),
		ParseTimings:            stored.ParseTimings(),
		CreatedAt:               stored.CreatedAt(),
		Transitions:             stored.Transitions(),
		Notices:                 stored.Notices(),
		Round:                   stored.Round(),
		Bootstrap:               stored.IsBootstrap(),
		Rebaseline:              stored.IsRebaseline(),
		Repo:                    stored.Repo(),
		CommitSHA:               stored.CommitSHA(),
		RejectionPayload:        from.RejectionPayload(),
		VerifiesReleaseID:       stored.VerifiesReleaseID(),
		Try:                     stored.Try(),
		SourceOverlayURI:        stored.SourceOverlayURI(),
	})
}

var _ repository.ReleaseCheckRepository = (*fakeReleaseCheckRepo)(nil)

// The fake's failed-log erasure methods meet the same contract as the Postgres adapter.
func TestFakeReleaseCheckRepo_FailedLogErasureContract(t *testing.T) {
	repositorytest.RunReleaseCheckFailedLogErasureContract(t, func(*testing.T) repository.ReleaseCheckRepository {
		return &fakeReleaseCheckRepo{store: newFakeStore()}
	})
}

// --- fakeLiveReleaseRepo ---

type fakeLiveReleaseRepo struct {
	store *fakeStore
}

func (f *fakeLiveReleaseRepo) Get(_ context.Context) (*release.LiveRelease, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if f.store.live == nil {
		return release.NewLiveRelease(), nil
	}
	return f.store.live, nil
}

func (f *fakeLiveReleaseRepo) Upsert(_ context.Context, live *release.LiveRelease) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.live = live
	f.store.cpUpsertCalls++
	return nil
}

var _ repository.LiveReleaseRepository = (*fakeLiveReleaseRepo)(nil)

// LastPromotionSeq returns the last seq the fake sequence handed out.
func (s *fakeStore) LastPromotionSeq() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSeq
}

// --- fakePromotionSequenceRepo ---

// fakePromotionSequenceRepo hands out seqs from the shared store, one higher
// than the last, as the Postgres row does.
type fakePromotionSequenceRepo struct{ store *fakeStore }

func (f *fakePromotionSequenceRepo) Next(_ context.Context) (int64, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.lastSeq++
	return f.store.lastSeq, nil
}

var _ repository.PromotionSequenceRepository = (*fakePromotionSequenceRepo)(nil)

// --- fakeMaxJobSizeRepo ---

// toldMaxJobSize is one tenant's maximum Job size and when it was told.
type toldMaxJobSize struct {
	toldAt time.Time
	most   pkg_model.MaxJobSizes
}

type fakeMaxJobSizeRepo struct{ store *fakeStore }

func (f *fakeMaxJobSizeRepo) Save(_ context.Context, tenantID string, toldAt time.Time, most pkg_model.MaxJobSizes) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if kept, ok := f.store.maxJobSizes[tenantID]; !ok || kept.toldAt.Before(toldAt) {
		f.store.maxJobSizes[tenantID] = toldMaxJobSize{toldAt: toldAt, most: most}
	}
	return nil
}

func (f *fakeMaxJobSizeRepo) Get(_ context.Context, tenantID string) (pkg_model.MaxJobSizes, bool, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	kept, ok := f.store.maxJobSizes[tenantID]
	return kept.most, ok, nil
}

var _ repository.MaxJobSizeRepository = (*fakeMaxJobSizeRepo)(nil)

// The fake meets the same contract as the Postgres adapter.
func TestFakeMaxJobSizeRepo_Contract(t *testing.T) {
	repositorytest.RunMaxJobSizeContract(t, func(*testing.T) repository.MaxJobSizeRepository {
		return &fakeMaxJobSizeRepo{store: newFakeStore()}
	})
}

// --- fakeProductionPointerRepo ---

type fakeProductionPointerRepo struct {
	store *fakeStore
}

func (f *fakeProductionPointerRepo) List(_ context.Context) ([]*release.ProductionPointer, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	out := make([]*release.ProductionPointer, 0, len(f.store.productionPointers))
	for _, pointer := range f.store.productionPointers {
		out = append(out, pointer)
	}
	return out, nil
}

func (f *fakeProductionPointerRepo) Get(_ context.Context, projectName string) (*release.ProductionPointer, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	return f.store.productionPointers[projectName], nil
}

func (f *fakeProductionPointerRepo) Upsert(_ context.Context, pointer *release.ProductionPointer) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.productionPointers[pointer.ProjectName()] = pointer
	return nil
}

func (f *fakeProductionPointerRepo) ProjectsWithKind(_ context.Context, kind release.ManifestKind) ([]string, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	var names []string
	for name, pointer := range f.store.productionPointers {
		if pointer.ManifestKind() == kind {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names, nil
}

var _ repository.ProductionPointerRepository = (*fakeProductionPointerRepo)(nil)

// --- fakeOutbox ---

// fakeOutbox records every pkgoutbox.Entry written by handlers. Tests inspect
// the recorded entries via the fakeStore.OutboxEntries() accessor. The
// consume-side methods (GetPendingBatch, MarkProcessed, MarkFailed,
// IncrementRetry) are no-ops because handler tests do not exercise the
// publisher path.
type fakeOutbox struct {
	store *fakeStore
}

func (f *fakeOutbox) Create(_ context.Context, entry *pkgoutbox.Entry) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.entries = append(f.store.entries, entry)
	return nil
}

func (f *fakeOutbox) GetPendingBatch(_ context.Context, _ int) ([]*pkgoutbox.Entry, error) {
	return nil, nil
}

func (f *fakeOutbox) MarkProcessed(_ context.Context, _ uuid.UUID) error        { return nil }
func (f *fakeOutbox) MarkProcessedBatch(_ context.Context, _ []uuid.UUID) error { return nil }
func (f *fakeOutbox) MarkFailed(_ context.Context, _ uuid.UUID, _ string) error {
	return nil
}
func (f *fakeOutbox) IncrementRetry(_ context.Context, _ uuid.UUID) error { return nil }

var _ pkgoutbox.Repository = (*fakeOutbox)(nil)

// --- fakeMessageProcessing ---

// fakeMessageProcessing is a no-op implementation of messageprocessing.Repository.
// Handler tests do not exercise the dedup path; an always-insert (new UUID,
// inserted=true) stance keeps handlers that call InsertIfNotExists happy.
type fakeMessageProcessing struct{}

func (fakeMessageProcessing) InsertIfNotExists(_ context.Context, _ *messageprocessing.MessageProcessing) (uuid.UUID, bool, error) {
	return uuid.New(), true, nil
}

func (fakeMessageProcessing) AlreadyProcessed(_ context.Context, _, _ string, _ *uuid.UUID) (bool, error) {
	return false, nil
}

func (fakeMessageProcessing) GetByMessageIDAndStream(_ context.Context, _, _ string) (*messageprocessing.MessageProcessing, error) {
	return nil, nil
}

func (fakeMessageProcessing) GetByID(_ context.Context, _ uuid.UUID) (*messageprocessing.MessageProcessing, error) {
	return nil, nil
}

func (fakeMessageProcessing) UpdateState(_ context.Context, _ uuid.UUID, _ string) error {
	return nil
}

func (fakeMessageProcessing) DeleteOlderThan(_ context.Context, _ time.Duration, _ int) (int64, error) {
	return 0, nil
}

var _ messageprocessing.Repository = (*fakeMessageProcessing)(nil)

// --- fakeFixes ---

// fakeFixes is a stub ports.FixReader. items is returned verbatim
// unless err is set, in which case err is returned instead — letting tests
// simulate the agent-remediation gRPC call being unavailable.
type fakeFixes struct {
	items []ports.FixSummary
	err   error
}

func (f *fakeFixes) ListFixesForRelease(_ context.Context, _ string) ([]ports.FixSummary, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.items, nil
}

var _ ports.FixReader = (*fakeFixes)(nil)

// --- fakeTopologies ---

// fakeTopologies is an in-memory ports.TopologyArtifactStore. Write stores a
// copy under the URI the S3 adapter would use, with a checksum of the
// topology's JSON. Load returns a copy, reporting ErrTopologyArtifactNotFound
// for an unknown URI, ErrTopologyArtifactCorrupt when the ref's checksum
// differs from the stored one, and the error failLoad registered for a URI.
type fakeTopologies struct {
	mu       sync.Mutex
	byURI    map[string]fakeArtifact
	failures map[string]error
}

type fakeArtifact struct {
	sha256 string
	topo   release.Topology
}

func newFakeTopologies() *fakeTopologies {
	return &fakeTopologies{byURI: map[string]fakeArtifact{}, failures: map[string]error{}}
}

func (f *fakeTopologies) Write(_ context.Context, releaseID string, topo release.Topology) (release.TopologyRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, err := json.Marshal(topo)
	if err != nil {
		return release.TopologyRef{}, err
	}
	sum := sha256.Sum256(raw)
	ref := release.TopologyRef{
		URI:       "s3://continuo/tenants/default/topologies/" + releaseID + "/topology.json.gz",
		SHA256:    hex.EncodeToString(sum[:]),
		NodeCount: len(topo),
	}
	f.byURI[ref.URI] = fakeArtifact{sha256: ref.SHA256, topo: slices.Clone(topo)}
	return ref, nil
}

func (f *fakeTopologies) Load(_ context.Context, ref release.TopologyRef) (release.Topology, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.failures[ref.URI]; ok {
		return nil, err
	}
	a, ok := f.byURI[ref.URI]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ports.ErrTopologyArtifactNotFound, ref.URI)
	}
	if a.sha256 != ref.SHA256 {
		return nil, fmt.Errorf("%w: %s", ports.ErrTopologyArtifactCorrupt, ref.URI)
	}
	return slices.Clone(a.topo), nil
}

// failLoad makes every Load of uri return err.
func (f *fakeTopologies) failLoad(uri string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures[uri] = err
}

var _ ports.TopologyArtifactStore = (*fakeTopologies)(nil)

// putTopology writes topo as releaseID's artifact through d.Topologies — the
// object topology-controller writes for a parsed check — and returns its
// reference.
func putTopology(t testing.TB, d *handlers.Deps, releaseID string, topo release.Topology) release.TopologyRef {
	t.Helper()
	ref, err := d.Topologies.Write(context.Background(), releaseID, topo)
	require.NoError(t, err)
	return ref
}

// topologyOf loads r's candidate topology through the artifact store, as
// every handler does.
func topologyOf(t *testing.T, d *handlers.Deps, r *releasecheck.Check) release.Topology {
	t.Helper()
	if r.CandidateTopologyRef().IsZero() {
		return nil
	}
	topo, err := d.Topologies.Load(context.Background(), r.CandidateTopologyRef())
	require.NoError(t, err)
	return topo
}

// storeOutage is an object-store error that reports an HTTP 503, as the AWS
// SDK's response errors do.
type storeOutage struct{}

func (storeOutage) Error() string       { return "s3: project unavailable" }
func (storeOutage) HTTPStatusCode() int { return 503 }

// seedProd writes topo as release releaseID's topology artifact through the
// Deps' artifact store and makes releaseID the live release, simulating a prior
// promotion. Handler tests use it to exercise the diff against production.
func seedProd(t testing.TB, deps *handlers.Deps, store *fakeStore, releaseID string, topo release.Topology, at time.Time) {
	t.Helper()
	ref, err := deps.Topologies.Write(context.Background(), releaseID, topo)
	require.NoError(t, err)
	store.SeedLiveRelease(release.RehydrateLiveRelease(releaseID, ref, 0, at))
}

// --- fakeUoW ---

// fakeUoW wraps the four fakes backed by a shared fakeStore. Begin/Commit/Rollback
// are no-ops so handler tests run without a database. Multiple fakeUoW instances
// created from the same store accumulate state together, matching how real
// handlers each obtain a fresh UoW from the factory while still seeing all
// writes from prior calls.
type fakeUoW struct {
	releases *fakeReleaseCheckRepo
	live     *fakeLiveReleaseRepo
	pointers *fakeProductionPointerRepo
	seq      *fakePromotionSequenceRepo
	most     *fakeMaxJobSizeRepo
	outbox   *fakeOutbox
	msgProc  fakeMessageProcessing
}

func newFakeUoW(store *fakeStore) *fakeUoW {
	return &fakeUoW{
		releases: &fakeReleaseCheckRepo{store: store},
		live:     &fakeLiveReleaseRepo{store: store},
		pointers: &fakeProductionPointerRepo{store: store},
		seq:      &fakePromotionSequenceRepo{store: store},
		most:     &fakeMaxJobSizeRepo{store: store},
		outbox:   &fakeOutbox{store: store},
	}
}

func (f *fakeUoW) ReleaseCheckRepo() repository.ReleaseCheckRepository           { return f.releases }
func (f *fakeUoW) LiveReleaseRepo() repository.LiveReleaseRepository             { return f.live }
func (f *fakeUoW) ProductionPointerRepo() repository.ProductionPointerRepository { return f.pointers }
func (f *fakeUoW) PromotionSequenceRepo() repository.PromotionSequenceRepository {
	return f.seq
}
func (f *fakeUoW) MaxJobSizeRepo() repository.MaxJobSizeRepository     { return f.most }
func (f *fakeUoW) OutboxRepo() pkgoutbox.Repository                    { return f.outbox }
func (f *fakeUoW) MessageProcessingRepo() messageprocessing.Repository { return f.msgProc }
func (f *fakeUoW) Begin(_ context.Context) error                       { return nil }
func (f *fakeUoW) Commit() error                                       { return nil }
func (f *fakeUoW) Rollback() error                                     { return nil }

// LockReleaseQueue is a no-op in the fake: unit tests execute sequentially,
// so the tx-scoped advisory lock semantics are proven end-to-end against
// real Postgres in integration_test/concurrent_advance_no_duplicate_test.go.
func (f *fakeUoW) LockReleaseQueue(_ context.Context) error { return nil }

var _ uow.UnitOfWork = (*fakeUoW)(nil)

// --- helpers ---

// newDeps constructs a Deps with a fakeClock pinned to now and NoOpTelemetry.
// Returns both the Deps and the fakeStore so tests can inspect accumulated state.
// Each call to Deps.NewUoW() returns a fresh fakeUoW backed by the same store,
// mirroring how production code wraps a *sqlx.DB pool per handler invocation.
func newDeps(now time.Time) (*handlers.Deps, *fakeStore) {
	store := newFakeStore()
	return &handlers.Deps{
		NewUoW:    func() uow.UnitOfWork { return newFakeUoW(store) },
		Clock:     &fakeClock{t: now},
		Telemetry: ports.NoOpTelemetry{},
		Logger:    slog.Default(),
		Fixes:     &fakeFixes{},

		Topologies: store.topologies,

		// The real encoder: the payload-shape assertions in these tests are
		// assertions about what actually reaches release.rejected:v1.
		Rejections:        serialization.ReleaseRejectedJSON{},
		RejectionPayloads: serialization.ReleaseRejectedJSON{},

		Family: warehouse.SchemaBound,
		Engine: "postgres",
	}, store
}

// outboxEntries returns a snapshot of the pkgoutbox.Entry slice recorded in the
// store. Use this in handler tests to inspect outbox state after handler calls.
func outboxEntries(store *fakeStore) []*pkgoutbox.Entry {
	return store.OutboxEntries()
}

// lastEntryOn returns the newest outbox entry the store holds for stream, or nil.
func lastEntryOn(s *fakeStore, stream string) *pkgoutbox.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.entries) - 1; i >= 0; i-- {
		if s.entries[i].StreamName == stream {
			return s.entries[i]
		}
	}
	return nil
}

// outcomeOf decodes the outcome field of a release_check.finished:v1 entry.
func outcomeOf(t *testing.T, e *pkgoutbox.Entry) string {
	t.Helper()
	require.NotNil(t, e, "expected a release_check.finished:v1 entry")
	var p struct {
		Outcome string `json:"outcome"`
	}
	require.NoError(t, json.Unmarshal(e.Payload, &p))
	return p.Outcome
}

// promotedEvent decodes the payload of a release.promoted:v1 outbox row.
func promotedEvent(t *testing.T, e *pkgoutbox.Entry) events.ReleasePromoted {
	t.Helper()
	require.NotNil(t, e, "expected a release.promoted:v1 outbox entry")
	require.Equal(t, streams.ReleasePromotedV1, e.StreamName)
	require.Equal(t, ports.ReleasePromotedEventType, e.EventType)
	var p events.ReleasePromoted
	require.NoError(t, json.Unmarshal(e.Payload, &p))
	return p
}
