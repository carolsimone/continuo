package runservice

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/num"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
)

// runSummaryTimeLayout is the RFC3339 UTC layout of a run summary's timestamps, to
// the millisecond: as exact as the stages of the run's attempts.
const runSummaryTimeLayout = "2006-01-02T15:04:05.000Z"

// operationName is the operation as the API names it: the empty operation is
// "run".
func operationName(op model.Operation) string {
	if op == model.OperationRun {
		return "run"
	}
	return string(op)
}

// toProtoFindings renders the findings of an attempt's dependents check; nil
// stays unset.
func toProtoFindings(f *seedreload.Findings) *runv1.DependentsCheckFindings {
	if f == nil {
		return nil
	}
	out := &runv1.DependentsCheckFindings{
		DropSemantics: f.DropSemantics,
		Completeness:  f.Completeness,
		Checked:       f.Checked,
		Dependents:    make([]*runv1.DependentObject, 0, len(f.Dependents)),
		Drops:         make([]*runv1.DependentDrop, 0, len(f.Drops)),
	}
	for _, d := range f.Dependents {
		out.Dependents = append(out.Dependents, &runv1.DependentObject{
			Schema: d.Schema, Name: d.Name, Kind: d.Kind, Owner: d.Owner,
			Depth: num.ClampInt32(d.Depth), Allowed: d.Allowed,
		})
	}
	for _, d := range f.Drops {
		out.Drops = append(out.Drops, &runv1.DependentDrop{Schema: d.Schema, Name: d.Name, Kind: d.Kind, Outcome: string(d.Outcome), Error: d.Error})
	}
	return out
}

// GetRun returns one run of the request's tenant; another tenant's run is
// NotFound.
func (s *Server) GetRun(ctx context.Context, req *runv1.GetRunRequest) (*runv1.RunResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	runID, err := parseUUID("run_id", req.GetRunId())
	if err != nil {
		return nil, err
	}
	detail, err := s.reads.Runs.GetRun(ctx, tenantID, runID)
	if errors.Is(err, repository.ErrRunNotFound) {
		return nil, status.Error(codes.NotFound, "run not found")
	}
	if err != nil {
		return nil, s.internalError("GetRun", err, "run_id", runID)
	}
	return &runv1.RunResponse{Run: toProtoRun(detail)}, nil
}

func toProtoRun(d projection.RunDetail) *runv1.Run {
	return &runv1.Run{
		RunId:              d.RunID.String(),
		ScheduleName:       d.ScheduleName,
		Kind:               d.Kind,
		Operation:          d.Operation,
		Status:             string(d.Status),
		FailureReason:      d.FailureReason,
		ReleaseId:          d.ReleaseID,
		PromotionSeq:       d.PromotionSeq,
		InitiatedBy:        d.InitiatedBy,
		CreatedAt:          timestamppb.New(d.CreatedAt),
		StartedAt:          timestampOrNil(d.StartedAt),
		CompletedAt:        timestampOrNil(d.CompletedAt),
		LastProgressAt:     timestampOrNil(d.LastProgressAt),
		CancelledAt:        timestampOrNil(d.CancelledAt),
		CancelledBy:        d.CancelledBy,
		CancellationReason: d.CancellationReason,
	}
}

// ListTasks returns one page of a run's tasks. A run that does not exist, or
// that belongs to another tenant, has no tasks.
func (s *Server) ListTasks(ctx context.Context, req *runv1.ListTasksRequest) (*runv1.ListTasksResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	runID, err := parseUUID("run_id", req.GetRunId())
	if err != nil {
		return nil, err
	}
	var statusFilter *run.TaskStatus
	if req.GetStatus() != "" {
		st, perr := run.ParseTaskStatus(req.GetStatus())
		if perr != nil {
			return nil, status.Errorf(codes.InvalidArgument, "status is not a task status: %q", req.GetStatus())
		}
		statusFilter = &st
	}

	tasks, total, err := s.reads.Runs.ListTasks(ctx, tenantID, runID, statusFilter, int(req.GetPageSize()), int(req.GetPageOffset()))
	if err != nil {
		return nil, s.internalError("ListTasks", err, "run_id", runID)
	}
	resp := &runv1.ListTasksResponse{
		Tasks:      make([]*runv1.Task, 0, len(tasks)),
		TotalCount: num.ClampInt32(total),
	}
	for _, t := range tasks {
		resp.Tasks = append(resp.Tasks, toProtoTask(t))
	}
	return resp, nil
}

func toProtoTask(t projection.TaskDetail) *runv1.Task {
	out := &runv1.Task{
		TaskId:         t.TaskID.String(),
		RunId:          t.RunID.String(),
		CreatedAt:      timestamppb.New(t.CreatedAt),
		ProjectName:    t.ProjectName,
		SchemaName:     t.SchemaName,
		TableName:      t.TableName,
		JobName:        t.JobName,
		Status:         string(t.Status),
		Attempt:        num.ClampInt32(t.Attempt),
		MaxRetries:     num.ClampInt32(t.MaxRetries),
		WaitReason:     string(t.WaitReason),
		WaitingOnRunId: uuidOrEmpty(t.WaitingOnRunID),
		WaitingSince:   timestampOrNil(t.WaitingSince),
		Operation:      operationName(t.Operation),
		PlanReason:     t.PlanReason,
	}
	// A cancel stamps every task it asks to stop, so a stopping task that then
	// succeeds or fails still holds the stamps; only a cancelled task was
	// cancelled.
	if t.Status == run.TaskStatusCancelled {
		out.CancelledAt = timestampOrNil(t.CancelledAt)
		out.CancelledBy = t.CancelledBy
	}
	return out
}

// ListRunAttempts returns one page of a run's task attempts. A run that does
// not exist, or that belongs to another tenant, has no attempts.
func (s *Server) ListRunAttempts(ctx context.Context, req *runv1.ListRunAttemptsRequest) (*runv1.ListRunAttemptsResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	runID, err := parseUUID("run_id", req.GetRunId())
	if err != nil {
		return nil, err
	}
	var taskID *uuid.UUID
	if req.GetTaskId() != "" {
		id, perr := parseUUID("task_id", req.GetTaskId())
		if perr != nil {
			return nil, perr
		}
		taskID = &id
	}

	rows, total, err := s.reads.Attempts.ListRunAttempts(ctx, tenantID, runID, taskID, int(req.GetPageSize()), int(req.GetPageOffset()))
	if err != nil {
		return nil, s.internalError("ListRunAttempts", err, "run_id", runID, "task_id", req.GetTaskId())
	}
	resp := &runv1.ListRunAttemptsResponse{
		Attempts:   make([]*runv1.TaskAttempt, 0, len(rows)),
		TotalCount: num.ClampInt32(total),
	}
	for _, a := range rows {
		resp.Attempts = append(resp.Attempts, toProtoAttempt(a))
	}
	return resp, nil
}

func toProtoAttempt(a runreads.Attempt) *runv1.TaskAttempt {
	out := &runv1.TaskAttempt{
		TaskId:        a.TaskID.String(),
		ProjectName:   a.ProjectName,
		Attempt:       num.ClampInt32(a.Attempt),
		JobName:       a.JobName,
		Status:        a.Status,
		FailureClass:  stringOrEmpty(a.FailureClass),
		FailureReason: stringOrEmpty(a.FailureReason),
		DispatchedAt:  timestamppb.New(a.DispatchedAt),
		QueuedAt:      timestampOrNil(a.QueuedAt),
		StartedAt:     timestampOrNil(a.StartedAt),
		FinishedAt:    timestampOrNil(a.FinishedAt),
		ErrorMessage:  stringOrEmpty(a.ErrorMessage),
		LogS3Key:      stringOrEmpty(a.LogS3Key),
		RunResultsUri: stringOrEmpty(a.RunResultsURI),
		Telemetry:     toProtoTelemetry(a),
	}
	out.DependentsCheck = toProtoFindings(a.DependentsCheck)
	if a.ExitCode != nil {
		out.ExitCode = num.ClampInt32(*a.ExitCode)
	}
	if a.ExecutionSeconds != nil {
		out.ExecutionSeconds = *a.ExecutionSeconds
	}
	return out
}

// toProtoTelemetry is where a's time went, where its pod ran and what was
// measured of it; nil on an attempt with no stages: it was refused, so it has none
// of it.
func toProtoTelemetry(a runreads.Attempt) *runv1.AttemptTelemetry {
	if len(a.Stages) == 0 {
		return nil
	}
	out := &runv1.AttemptTelemetry{
		Stages:            make([]*runv1.AttemptStage, 0, len(a.Stages)),
		WholeMilliseconds: a.Whole.Milliseconds(),
		EndRecordedAt:     timestampOrNil(a.EndRecordedAt),
	}
	for _, s := range a.Stages {
		out.Stages = append(out.Stages, &runv1.AttemptStage{Stage: string(s.Name), State: string(s.State), Milliseconds: s.Length.Milliseconds()})
	}
	if t := a.Telemetry; t != nil {
		out.TaskReadyAt, out.JobCreatedAt = timestampOrNil(t.TaskReadyAt), timestampOrNil(t.JobCreatedAt)
		out.PodHasMachineAt = timestampOrNil(t.PodHasMachineAt)
		out.PodName, out.MachineName, out.MemoryLimitBytes = t.PodName, t.MachineName, t.MemoryLimitBytes
		out.MainContainerStartedAt, out.CodeStartedAt = timestampOrNil(t.MainContainerStartedAt), timestampOrNil(t.CodeStartedAt)
		out.RuntimeExitedAt = timestampOrNil(t.RuntimeExitedAt)
		if used := t.Measured.CPUTime; used != nil {
			out.CpuTimeMilliseconds = new(used.Milliseconds())
		}
		out.MemoryPeakBytes = t.Measured.MemoryPeakBytes
		out.QueryTotals = toProtoQueryTotals(t.Measured.QueryTotals)
	}
	return out
}

// GetRunGraph returns a run's tasks and dependencies in the run's own release.
// A run that does not exist, or that belongs to another tenant, has no nodes.
func (s *Server) GetRunGraph(ctx context.Context, req *runv1.GetRunGraphRequest) (*runv1.GetRunGraphResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	runID, err := parseUUID("run_id", req.GetRunId())
	if err != nil {
		return nil, err
	}
	g, err := s.reads.Graphs.GetRunGraph(ctx, tenantID, runID)
	if err != nil {
		return nil, s.internalError("GetRunGraph", err, "run_id", runID)
	}
	resp := &runv1.GetRunGraphResponse{
		Nodes:              make([]*runv1.RunGraphNode, 0, len(g.Nodes)),
		Edges:              make([]*runv1.RunGraphEdge, 0, len(g.Edges)),
		RunPromotionSeq:    g.RunPromotionSeq,
		LatestPromotionSeq: g.LatestPromotionSeq,
	}
	for _, n := range g.Nodes {
		resp.Nodes = append(resp.Nodes, &runv1.RunGraphNode{
			ProjectName:    n.ProjectName,
			SchemaName:     n.SchemaName,
			TableName:      n.TableName,
			ScheduleName:   n.ScheduleName,
			NodeType:       n.NodeType,
			Status:         string(n.Status),
			TaskId:         n.TaskID.String(),
			WaitReason:     string(n.WaitReason),
			WaitingOnRunId: uuidOrEmpty(n.WaitingOnRunID),
			WaitingSince:   rfc3339OrEmpty(n.WaitingSince),
			Operation:      operationName(n.Operation),
			PlanReason:     n.PlanReason,
		})
	}
	for _, e := range g.Edges {
		resp.Edges = append(resp.Edges, &runv1.RunGraphEdge{FromNodeId: e.FromNodeID, ToNodeId: e.ToNodeID})
	}
	return resp, nil
}

// ListRuns returns one page of a schedule's completed runs, or of every run of
// a release of the kind asked for, newest first. Exactly one of schedule_name
// and release_id is required, and kind must be empty or a run kind.
func (s *Server) ListRuns(ctx context.Context, req *runv1.ListRunsRequest) (*runv1.ListRunsResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	if (req.GetScheduleName() == "") == (req.GetReleaseId() == "") {
		return nil, status.Error(codes.InvalidArgument, "exactly one of schedule_name and release_id is required")
	}
	if kind := req.GetKind(); kind != "" && !run.Kind(kind).IsValid() {
		return nil, status.Errorf(codes.InvalidArgument, "invalid kind: %q", kind)
	}
	var runs []projection.RunSummary
	var total int
	if req.GetReleaseId() != "" {
		runs, total, err = s.reads.Graphs.ListReleaseRuns(ctx, tenantID, req.GetReleaseId(), req.GetKind(), int(req.GetPageSize()), int(req.GetPageOffset()))
	} else {
		runs, total, err = s.reads.Graphs.ListRuns(ctx, tenantID, req.GetScheduleName(), int(req.GetPageSize()), int(req.GetPageOffset()))
	}
	if err != nil {
		return nil, s.internalError("ListRuns", err, "schedule_name", req.GetScheduleName(), "release_id", req.GetReleaseId())
	}
	resp := &runv1.ListRunsResponse{
		Runs:       make([]*runv1.RunSummary, 0, len(runs)),
		TotalCount: num.ClampInt32(total),
	}
	for _, r := range runs {
		resp.Runs = append(resp.Runs, toProtoRunSummary(r))
	}
	return resp, nil
}

func toProtoRunSummary(r projection.RunSummary) *runv1.RunSummary {
	out := &runv1.RunSummary{
		RunId:         r.RunID.String(),
		ScheduleName:  r.ScheduleName,
		Status:        string(r.Status),
		CreatedAt:     r.CreatedAt.UTC().Format(runSummaryTimeLayout),
		FailureReason: string(r.FailureReason),
		Kind:          string(r.Kind),
		ReleaseId:     r.ReleaseID,
	}
	if r.CompletedAt != nil {
		out.CompletedAt = r.CompletedAt.UTC().Format(runSummaryTimeLayout)
	}
	return out
}

// ListActiveRunDrifts returns the live promotion seq and every schedule's
// newest active run with the promotion seq of its release.
func (s *Server) ListActiveRunDrifts(ctx context.Context, _ *runv1.ListActiveRunDriftsRequest) (*runv1.ListActiveRunDriftsResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	latest, drifts, err := s.reads.Graphs.ListActiveRunDrifts(ctx, tenantID)
	if err != nil {
		return nil, s.internalError("ListActiveRunDrifts", err)
	}
	resp := &runv1.ListActiveRunDriftsResponse{
		LatestPromotionSeq: latest,
		ActiveRuns:         make([]*runv1.ActiveRunDrift, 0, len(drifts)),
	}
	for _, d := range drifts {
		resp.ActiveRuns = append(resp.ActiveRuns, &runv1.ActiveRunDrift{
			ScheduleName: d.ScheduleName, RunId: d.RunID.String(), RunPromotionSeq: d.RunPromotionSeq,
		})
	}
	return resp, nil
}
