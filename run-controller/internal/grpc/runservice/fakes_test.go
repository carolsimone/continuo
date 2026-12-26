package runservice_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/domain/schedule"
	"github.com/carolsimone/continuo/run-controller/domain/seeds"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/internal/grpc/runservice"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
	"github.com/carolsimone/continuo/run-controller/service/schedules"
)

const (
	tenantA = "default"
	tenantB = "acme"
)

// ctxOf is the context of a request that acts for tenant.
func ctxOf(tenant string) context.Context {
	return identity.WithTenant(context.Background(), tenant)
}

var errBoom = errors.New("boom")

// fakeStore holds the rows every fake read port serves, keyed by tenant, and
// records the arguments of the last read of each port.
type fakeStore struct {
	runs      map[string]map[uuid.UUID]projection.RunDetail
	tasks     map[string]map[uuid.UUID][]projection.TaskDetail
	attempts  map[string]map[uuid.UUID][]projection.TaskAttempt
	graphs    map[string]map[uuid.UUID]projection.RunGraph
	drifts    map[string][]projection.ActiveRunDrift
	latest    map[string]int64
	completed map[string][]projection.RunSummary
	// queryLists are the attempts of tenantA with their query lists.
	queryLists *repositorytest.FakeAttempts
	// timedRuns are the runs of schedules with the moments of their attempts.
	timedRuns *repositorytest.FakeTimedRuns
	// releaseRuns are the runs of every release, by tenant.
	releaseRuns map[string][]projection.RunSummary
	// outages are the open view outages by tenant and node key.
	outages map[string]map[topology.NodeKey]seeds.ViewOutage

	// The node and schedule rows below belong to tenantA; a read for another
	// tenant sees none of them.
	nodeTasks    []*projection.NodeRun
	nodes        []*projection.NodeSummary
	nodeNames    []string
	nodeProjects []string

	// The schedules service's answers, by tenant, and the arguments of its
	// last call.
	scheduleSummaries map[string][]schedules.Summary
	upserted          *upsertCall
	upsertOut         *schedule.Schedule
	upsertNext        []time.Time
	deleted           []string
	previewed         [2]string
	previewWords      string
	previewNext       []time.Time
	scheduleErr       error

	// The live release's schedule views, by tenant: the graph of each schedule
	// and the summaries of all of them.
	scheduleGraphs map[string]map[string]topology.ScheduleGraph
	summaries      map[string]topology.ScheduleSummaries

	failWith error

	// now is the time on run-controller's clock.
	now time.Time

	// Arguments of the last read.
	taskFilter            *run.TaskStatus
	taskLimit, taskOffset int
	attemptTaskID         *uuid.UUID
	attemptLimit          int
	attemptOffset         int
	runsLimit, runsOffset int
	releaseRunsKind       string
	nodeTasksOperation    model.Operation
	nodesOperation        model.Operation
	nodesSearch           string
	nodesProject          string
	nodesDormantOnly      bool
	nodesLimit            int
	nodesOffset           int
	nodeNamesProject      string
}

func newStore() *fakeStore {
	return &fakeStore{
		runs:      map[string]map[uuid.UUID]projection.RunDetail{},
		tasks:     map[string]map[uuid.UUID][]projection.TaskDetail{},
		attempts:  map[string]map[uuid.UUID][]projection.TaskAttempt{},
		graphs:    map[string]map[uuid.UUID]projection.RunGraph{},
		drifts:    map[string][]projection.ActiveRunDrift{},
		latest:    map[string]int64{},
		completed: map[string][]projection.RunSummary{},

		queryLists:  &repositorytest.FakeAttempts{TenantID: tenantA},
		timedRuns:   &repositorytest.FakeTimedRuns{},
		releaseRuns: map[string][]projection.RunSummary{},
		outages:     map[string]map[topology.NodeKey]seeds.ViewOutage{},

		scheduleSummaries: map[string][]schedules.Summary{},

		scheduleGraphs: map[string]map[string]topology.ScheduleGraph{},
		summaries:      map[string]topology.ScheduleSummaries{},
	}
}

func (s *fakeStore) putScheduleGraph(tenant, schedule string, g topology.ScheduleGraph) {
	if s.scheduleGraphs[tenant] == nil {
		s.scheduleGraphs[tenant] = map[string]topology.ScheduleGraph{}
	}
	s.scheduleGraphs[tenant][schedule] = g
}

func (s *fakeStore) putRun(tenant string, r projection.RunDetail) {
	if s.runs[tenant] == nil {
		s.runs[tenant] = map[uuid.UUID]projection.RunDetail{}
	}
	s.runs[tenant][r.RunID] = r
}

func (s *fakeStore) putTasks(tenant string, runID uuid.UUID, tasks ...projection.TaskDetail) {
	if s.tasks[tenant] == nil {
		s.tasks[tenant] = map[uuid.UUID][]projection.TaskDetail{}
	}
	s.tasks[tenant][runID] = tasks
}

func (s *fakeStore) putAttempts(tenant string, runID uuid.UUID, attempts ...projection.TaskAttempt) {
	if s.attempts[tenant] == nil {
		s.attempts[tenant] = map[uuid.UUID][]projection.TaskAttempt{}
	}
	s.attempts[tenant][runID] = attempts
}

func (s *fakeStore) putGraph(tenant string, runID uuid.UUID, g projection.RunGraph) {
	if s.graphs[tenant] == nil {
		s.graphs[tenant] = map[uuid.UUID]projection.RunGraph{}
	}
	s.graphs[tenant][runID] = g
}

// The fakes below are the read ports of the run reads over fakeStore.

type fakeRunDetails struct{ *fakeStore }

var _ repository.RunDetailReader = fakeRunDetails{}

func (f fakeRunDetails) GetRunDetail(_ context.Context, tenantID string, runID uuid.UUID) (projection.RunDetail, error) {
	if f.failWith != nil {
		return projection.RunDetail{}, f.failWith
	}
	r, ok := f.runs[tenantID][runID]
	if !ok {
		return projection.RunDetail{}, repository.ErrRunNotFound
	}
	return r, nil
}

type fakeTaskDetails struct{ *fakeStore }

var _ repository.TaskDetailReader = fakeTaskDetails{}

func (f fakeTaskDetails) ListRunTasks(_ context.Context, tenantID string, runID uuid.UUID, status *run.TaskStatus, limit, offset int) ([]projection.TaskDetail, int, error) {
	f.taskFilter, f.taskLimit, f.taskOffset = status, limit, offset
	if f.failWith != nil {
		return nil, 0, f.failWith
	}
	var matching []projection.TaskDetail
	for _, t := range f.tasks[tenantID][runID] {
		if status == nil || t.Status == *status {
			matching = append(matching, t)
		}
	}
	total := len(matching)
	if offset >= len(matching) {
		return nil, total, nil
	}
	end := min(offset+limit, len(matching))
	return matching[offset:end], total, nil
}

type fakeAttempts struct{ *fakeStore }

var _ repository.TaskAttemptReader = fakeAttempts{}

func (f fakeAttempts) ListRunAttempts(_ context.Context, tenantID string, runID uuid.UUID, taskID *uuid.UUID, pageSize, pageOffset int) ([]projection.TaskAttempt, int, error) {
	f.attemptTaskID, f.attemptLimit, f.attemptOffset = taskID, pageSize, pageOffset
	if f.failWith != nil {
		return nil, 0, f.failWith
	}
	var matching []projection.TaskAttempt
	for _, a := range f.attempts[tenantID][runID] {
		if taskID == nil || a.TaskID == *taskID {
			matching = append(matching, a)
		}
	}
	return matching, len(matching), nil
}

// fakeQueryLists reads the query lists of the store.
type fakeQueryLists struct{ *fakeStore }

var _ repository.QueryListReader = fakeQueryLists{}

func (f fakeQueryLists) GetAttemptQueries(ctx context.Context, tenantID string, taskID uuid.UUID, attempt int32) (projection.AttemptQueries, error) {
	if f.failWith != nil {
		return projection.AttemptQueries{}, f.failWith
	}
	return f.queryLists.GetAttemptQueries(ctx, tenantID, taskID, attempt)
}

// fakeTimedRuns reads the timed runs of the store.
type fakeTimedRuns struct{ *fakeStore }

var _ repository.TimedRunReader = fakeTimedRuns{}

func (f fakeTimedRuns) ListTimedRuns(ctx context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error) {
	if f.failWith != nil {
		return nil, f.failWith
	}
	return f.timedRuns.ListTimedRuns(ctx, tenantID, scheduleName, limit)
}

type fakeRunReads struct{ *fakeStore }

var _ repository.RunReadRepository = fakeRunReads{}

func (f fakeRunReads) GetRunGraph(_ context.Context, tenantID string, runID uuid.UUID) (projection.RunGraph, error) {
	if f.failWith != nil {
		return projection.RunGraph{}, f.failWith
	}
	g, ok := f.graphs[tenantID][runID]
	if !ok {
		return projection.RunGraph{LatestPromotionSeq: f.latest[tenantID]}, nil
	}
	return g, nil
}

func (f fakeRunReads) ListCompletedRuns(_ context.Context, tenantID, scheduleName string, limit, offset int) ([]projection.RunSummary, int, error) {
	f.runsLimit, f.runsOffset = limit, offset
	if f.failWith != nil {
		return nil, 0, f.failWith
	}
	var matching []projection.RunSummary
	for _, r := range f.completed[tenantID] {
		if r.ScheduleName == scheduleName {
			matching = append(matching, r)
		}
	}
	return matching, len(matching), nil
}

func (f fakeRunReads) ListReleaseRuns(_ context.Context, tenantID, releaseID, kind string, limit, offset int) ([]projection.RunSummary, int, error) {
	f.runsLimit, f.runsOffset, f.releaseRunsKind = limit, offset, kind
	if f.failWith != nil {
		return nil, 0, f.failWith
	}
	var matching []projection.RunSummary
	for _, r := range f.releaseRuns[tenantID] {
		if r.ReleaseID == releaseID && (kind == "" || string(r.Kind) == kind) {
			matching = append(matching, r)
		}
	}
	return matching, len(matching), nil
}

func (f fakeRunReads) ListActiveRunDrifts(_ context.Context, tenantID string) (int64, []projection.ActiveRunDrift, error) {
	if f.failWith != nil {
		return 0, nil, f.failWith
	}
	return f.latest[tenantID], f.drifts[tenantID], nil
}

func (f fakeRunReads) LastSuccessDurations(context.Context, string, []run.NodeID) (map[run.NodeID]time.Duration, error) {
	return nil, nil
}

type fakeOutages struct{ *fakeStore }

var _ repository.ViewOutageReader = fakeOutages{}

func (f fakeOutages) Get(_ context.Context, tenantID string, key topology.NodeKey) (seeds.ViewOutage, bool, error) {
	if f.failWith != nil {
		return seeds.ViewOutage{}, false, f.failWith
	}
	o, ok := f.outages[tenantID][key]
	return o, ok, nil
}

type fakeNodes struct{ *fakeStore }

var _ repository.NodeReader = fakeNodes{}

func (f fakeNodes) ListNodeTasks(_ context.Context, tenantID, _, _, _ string, operation model.Operation, limit int) ([]*projection.NodeRun, error) {
	f.nodeTasksOperation = operation
	if f.failWith != nil {
		return nil, f.failWith
	}
	if tenantID != tenantA {
		return nil, nil
	}
	if limit <= 0 || limit > 50 {
		limit = 50
	}
	return f.nodeTasks[:min(limit, len(f.nodeTasks))], nil
}

func (f fakeNodes) ListNodes(_ context.Context, tenantID, search, projectName string, operation model.Operation, dormantOnly bool, limit, offset int) ([]*projection.NodeSummary, int, error) {
	f.nodesSearch, f.nodesProject, f.nodesOperation, f.nodesLimit, f.nodesOffset = search, projectName, operation, limit, offset
	f.nodesDormantOnly = dormantOnly
	if f.failWith != nil {
		return nil, 0, f.failWith
	}
	if tenantID != tenantA {
		return nil, 0, nil
	}
	return f.nodes, len(f.nodes), nil
}

func (f fakeNodes) ListNodeNames(_ context.Context, tenantID, projectName string) ([]string, error) {
	f.nodeNamesProject = projectName
	if f.failWith != nil {
		return nil, f.failWith
	}
	if tenantID != tenantA {
		return nil, nil
	}
	return f.nodeNames, nil
}

func (f fakeNodes) ListNodeProjects(_ context.Context, tenantID string) ([]string, error) {
	if f.failWith != nil {
		return nil, f.failWith
	}
	if tenantID != tenantA {
		return nil, nil
	}
	return f.nodeProjects, nil
}

type fakeScheduleGraphs struct{ *fakeStore }

var _ repository.ScheduleGraphRepository = fakeScheduleGraphs{}

func (f fakeScheduleGraphs) Graph(_ context.Context, tenantID, scheduleName string) (topology.ScheduleGraph, error) {
	if f.failWith != nil {
		return topology.ScheduleGraph{}, f.failWith
	}
	return f.scheduleGraphs[tenantID][scheduleName], nil
}

func (f fakeScheduleGraphs) Summaries(_ context.Context, tenantID string) (topology.ScheduleSummaries, error) {
	if f.failWith != nil {
		return topology.ScheduleSummaries{}, f.failWith
	}
	return f.summaries[tenantID], nil
}

// upsertCall is the arguments of one call of the schedules service's Upsert.
type upsertCall struct {
	tenant string
	in     schedules.UpsertInput
	by     string
}

// fakeSchedules is the schedules service over fakeStore: List answers the
// tenant's summaries and fails with failWith; the other calls record their
// arguments and answer what the store holds, or scheduleErr.
type fakeSchedules struct{ *fakeStore }

var _ runservice.Schedules = fakeSchedules{}

func (f fakeSchedules) Upsert(_ context.Context, tenantID string, in schedules.UpsertInput, by string) (*schedule.Schedule, []time.Time, error) {
	f.upserted = &upsertCall{tenant: tenantID, in: in, by: by}
	if f.scheduleErr != nil {
		return nil, nil, f.scheduleErr
	}
	return f.upsertOut, f.upsertNext, nil
}

func (f fakeSchedules) Delete(_ context.Context, tenantID, name string) error {
	f.deleted = append(f.deleted, tenantID+"/"+name)
	return f.scheduleErr
}

func (f fakeSchedules) Preview(_ context.Context, cron, timezone string) (string, []time.Time, error) {
	f.previewed = [2]string{cron, timezone}
	if f.scheduleErr != nil {
		return "", nil, f.scheduleErr
	}
	return f.previewWords, f.previewNext, nil
}

func (f fakeSchedules) List(_ context.Context, tenantID string) ([]schedules.Summary, error) {
	if f.failWith != nil {
		return nil, f.failWith
	}
	return f.scheduleSummaries[tenantID], nil
}

// newServer builds the RunService server over the fakes of store, with no
// commands.
func newServer(store *fakeStore) *runservice.Server {
	return runservice.NewServer(readsOf(store), nil, fakeSchedules{store}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// newCommandServer builds the RunService server over the fakes of store, whose
// commands and rebase previews cmds answers.
func newCommandServer(store *fakeStore, cmds *fakeCommands) *runservice.Server {
	reads := readsOf(store)
	reads.Rebases = cmds
	return runservice.NewServer(reads, cmds, fakeSchedules{store}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// storeClock is a run-controller clock that reads the store's now.
type storeClock struct{ *fakeStore }

func (c storeClock) Now() time.Time { return c.now }

// readsOf is the read services over the fakes of store.
func readsOf(store *fakeStore) runservice.Reads {
	return runservice.Reads{
		Runs:     runreads.NewRunDetails(fakeRunDetails{store}, fakeTaskDetails{store}),
		Attempts: runreads.NewAttempts(fakeAttempts{store}, storeClock{store}),
		Queries:  runreads.NewQueryLists(fakeQueryLists{store}),
		Nodes:    runreads.NewNodes(fakeNodes{store}, fakeOutages{store}, 30*time.Minute, storeClock{store}),
		Graphs:   runreads.New(fakeRunReads{store}),
		Times:    runreads.NewScheduleTimes(fakeTimedRuns{store}, storeClock{store}),

		ScheduleGraphs: runreads.NewScheduleGraphs(fakeScheduleGraphs{store}),
	}
}
