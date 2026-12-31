package handlers_test

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// stubDeploymentsRepo captures Add calls for assertion without a real DB.
// stored holds the production deployments by "<task>/<attempt>": AddAttempt
// stores into it and LoadByTaskAttempt and HasAttemptAfter read it. A
// deployment in storedByRace is stored by another transaction when
// AddAttempt is called for its attempt, so that call stores nothing and
// reports false.
type stubDeploymentsRepo struct {
	mu           sync.Mutex
	added        []*model.Deployment
	stored       map[string]*model.Deployment
	storedByRace map[string]*model.Deployment
	addAttempts  int
	saved        []*model.Deployment
	// compiledProjects is the canned answer of CompiledProject: the project
	// of each release's compile.
	compiledProjects map[string]string
}

func attemptKey(taskID string, attempt int) string { return fmt.Sprintf("%s/%d", taskID, attempt) }

func (r *stubDeploymentsRepo) Add(_ context.Context, d *model.Deployment) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.added = append(r.added, d)
	return nil
}
func (r *stubDeploymentsRepo) LockOpenOfRun(context.Context, string) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *stubDeploymentsRepo) LoadForWorker(context.Context, uuid.UUID) (*model.Deployment, error) {
	return nil, sql.ErrNoRows
}

func (r *stubDeploymentsRepo) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return nil, time.Time{}, nil
}
func (r *stubDeploymentsRepo) LockUnansweredRun(context.Context, []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (r *stubDeploymentsRepo) LockAcceptedOnWorker(context.Context, string, string) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *stubDeploymentsRepo) Save(_ context.Context, d *model.Deployment) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saved = append(r.saved, d)
	return nil
}
func (r *stubDeploymentsRepo) GetByReleaseNode(_ context.Context, _ model.ReleaseCheckKey, _ string, _ model.Mode) (*model.Deployment, error) {
	return nil, nil
}
func (r *stubDeploymentsRepo) PendingValidationCount(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) (int, error) {
	return 0, nil
}
func (r *stubDeploymentsRepo) ListValidationResults(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *stubDeploymentsRepo) ListValidationByRelease(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *stubDeploymentsRepo) AddAttempt(_ context.Context, d *model.Deployment) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addAttempts++
	if r.stored == nil {
		r.stored = map[string]*model.Deployment{}
	}
	key := attemptKey(d.Command().TaskID, d.Command().Attempt)
	if other, ok := r.storedByRace[key]; ok {
		r.stored[key] = other
		delete(r.storedByRace, key)
	}
	if _, ok := r.stored[key]; ok {
		return false, nil
	}
	r.stored[key] = d
	return true, nil
}
func (r *stubDeploymentsRepo) LoadByTaskAttempt(_ context.Context, taskID string, attempt int) (*model.Deployment, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.stored[attemptKey(taskID, attempt)]
	return d, ok, nil
}
func (r *stubDeploymentsRepo) HasAttemptAfter(_ context.Context, taskID string, attempt int) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, d := range r.stored {
		if d.Command().TaskID == taskID && d.Command().Attempt > attempt {
			return true, nil
		}
	}
	return false, nil
}

func newFakeUoW(depl repository.DeploymentRepository, cancelled repository.CancelledRunsRepository) *fakes.FakeUnitOfWork {
	return &fakes.FakeUnitOfWork{Deployments: depl, Cancelled: cancelled}
}

// recordingCancelledRepo records the fences inserted and the holds of a run
// taken ("dispatch" or "fence"); Exists answers fenced.
type recordingCancelledRepo struct {
	mu       sync.Mutex
	inserted []uuid.UUID
	holds    []string
	fenced   bool
}

func (r *recordingCancelledRepo) HoldRunForDispatch(_ context.Context, _ uuid.UUID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.holds = append(r.holds, "dispatch")
	return nil
}

func (r *recordingCancelledRepo) HoldRunForFence(_ context.Context, _ uuid.UUID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.holds = append(r.holds, "fence")
	return nil
}

func (r *recordingCancelledRepo) Insert(_ context.Context, id uuid.UUID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inserted = append(r.inserted, id)
	return nil
}
func (r *recordingCancelledRepo) Exists(_ context.Context, _ uuid.UUID) (bool, error) {
	return r.fenced, nil
}
func (r *recordingCancelledRepo) DeleteOlderThan(_ context.Context, _ time.Duration) (int64, error) {
	return 0, nil
}

// fakeResolver is a ports.CommandResolver whose FullRefreshBlock answers from
// blocks, keyed "<project>/<node type>": every project is governed by its own
// override block, and a pair blocks does not hold is defined.
type fakeResolver struct {
	ports.CommandResolver
	blocks map[string]bool
}

func (r fakeResolver) FullRefreshBlock(projectName string, nt pkgmodel.NodeType) (string, bool) {
	defined, ok := r.blocks[projectName+"/"+string(nt)]
	return "projects." + projectName, defined || !ok
}

// recordingIntents is a worker intent repository: WorkerOf names worker (no
// worker when empty), AddClaim records the attempts claimed and AddStopRun
// the attempts each StopRun names, by run.
type recordingIntents struct {
	worker   string
	claims   []uuid.UUID
	stopRuns map[uuid.UUID][]uuid.UUID
}

func (r *recordingIntents) RunFile(context.Context, workerconn.Identity, uuid.UUID, string) (workerconn.FilePlace, bool, error) {
	return workerconn.FilePlace{}, false, nil
}

func (r *recordingIntents) WorkerOf(context.Context, string) (workerconn.TenantWorker, bool, error) {
	return workerconn.TenantWorker{ID: r.worker}, r.worker != "", nil
}
func (r *recordingIntents) AddRun(context.Context, workerconn.RunIntent) error { return nil }
func (r *recordingIntents) AddStop(context.Context, workerconn.Identity, uuid.UUID) error {
	return nil
}
func (r *recordingIntents) AddClaim(_ context.Context, _ workerconn.Identity, attempt uuid.UUID) error {
	r.claims = append(r.claims, attempt)
	return nil
}
func (r *recordingIntents) HoldLease(context.Context, string, workerconn.Lease) error { return nil }
func (r *recordingIntents) AddStopRun(_ context.Context, _ workerconn.Identity, run uuid.UUID, attempts []uuid.UUID) error {
	if r.stopRuns == nil {
		r.stopRuns = map[uuid.UUID][]uuid.UUID{}
	}
	r.stopRuns[run] = append(r.stopRuns[run], attempts...)
	return nil
}
func (r *recordingIntents) WithdrawUnsentRun(context.Context, uuid.UUID, pkgmodel.IntentWithdrawalReason) (bool, error) {
	return false, nil
}
func (r *recordingIntents) SaveDoneUpTo(context.Context, workerconn.Identity, uint64) error {
	return nil
}

// notifiedIntents is an intent notifier that records the workers it told of.
type notifiedIntents struct{ workers []workerconn.Identity }

func (n *notifiedIntents) Notify(_ context.Context, id workerconn.Identity) error {
	n.workers = append(n.workers, id)
	return nil
}

func (r *stubDeploymentsRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *stubDeploymentsRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

// recordedSchemas records each candidate schema a handler asked to create or
// drop, as "<release>/<schema>/<leg>", and stores nothing.
type recordedSchemas struct{ created, dropped, projects []string }

func (r *recordedSchemas) CreateSchema(_ context.Context, _ uow.UnitOfWork, check model.ReleaseCheckKey, project, schema string, gates model.Mode) error {
	r.created = append(r.created, check.ReleaseID+"/"+schema+"/"+string(gates))
	r.projects = append(r.projects, project)
	return nil
}

func (r *recordedSchemas) DropSchema(_ context.Context, _ uow.UnitOfWork, check model.ReleaseCheckKey, schema string) error {
	r.dropped = append(r.dropped, check.ReleaseID+"/"+schema)
	return nil
}

func (r *stubDeploymentsRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *stubDeploymentsRepo) CompiledProject(_ context.Context, check model.ReleaseCheckKey) (string, bool, error) {
	p, ok := r.compiledProjects[check.ReleaseID]
	return p, ok, nil
}

func (r *stubDeploymentsRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *stubDeploymentsRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}
