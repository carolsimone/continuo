package runservice

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/num"
	"github.com/carolsimone/continuo/run-controller/domain/seeds"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
)

// ListNodeTasks returns the most recent tasks of a node, newest run first, each
// with its attempts and where the time of each went, and the medians of the node's
// last succeeded runs. An operation the operation vocabulary does not declare is
// InvalidArgument.
func (s *Server) ListNodeTasks(ctx context.Context, req *runv1.ListNodeTasksRequest) (*runv1.ListNodeTasksResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	if req.GetProjectName() == "" || req.GetSchemaName() == "" || req.GetTableName() == "" {
		return nil, status.Error(codes.InvalidArgument, "project_name, schema_name and table_name are required")
	}
	operation, err := model.ParseOperation(req.GetOperation())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid operation: %v", err)
	}
	history, err := s.reads.Nodes.ListNodeTasks(ctx, tenantID, req.GetProjectName(), req.GetSchemaName(), req.GetTableName(), operation, int(req.GetLimit()))
	if err != nil {
		return nil, s.internalError("ListNodeTasks", err,
			"project", req.GetProjectName(), "schema", req.GetSchemaName(), "table", req.GetTableName())
	}
	outage, found, err := s.reads.Nodes.ViewOutage(ctx, tenantID, req.GetSchemaName(), req.GetTableName())
	if err != nil {
		return nil, s.internalError("ListNodeTasks", err,
			"project", req.GetProjectName(), "schema", req.GetSchemaName(), "table", req.GetTableName())
	}
	resp := &runv1.ListNodeTasksResponse{
		Tasks:   make([]*runv1.NodeTask, 0, len(history.Tasks)),
		Medians: toProtoMedians(history.Medians),
	}
	for _, t := range history.Tasks {
		resp.Tasks = append(resp.Tasks, toProtoNodeTask(t))
	}
	if found {
		resp.Outage = toProtoOutage(outage)
	}
	return resp, nil
}

func toProtoNodeTask(n runreads.NodeTask) *runv1.NodeTask {
	t := n.Task
	out := &runv1.NodeTask{
		RunId:          t.ScheduleID.String(),
		ScheduleName:   t.ScheduleName,
		Kind:           t.Kind,
		RunStatus:      t.TerminalStatus,
		TaskId:         t.TaskID.String(),
		TaskStatus:     string(t.TaskStatus),
		Attempt:        num.ClampInt32(t.Attempt),
		ImageTag:       t.ImageTag,
		CreatedAt:      t.CreatedAt.UTC().Format(time.RFC3339),
		Operation:      t.Operation,
		ContentHash:    t.ContentHash,
		NodeType:       t.NodeType,
		PlanReason:     t.PlanReason,
		WaitReason:     string(t.WaitReason),
		WaitingOnRunId: uuidOrEmpty(t.WaitingOnRunID),
		WaitingSince:   rfc3339OrEmpty(t.WaitingSince),

		BlockingObjects: t.BlockingObjects,
		Attempts:        make([]*runv1.TaskAttempt, 0, len(n.Attempts)),
	}
	for _, a := range n.Attempts {
		out.Attempts = append(out.Attempts, toProtoAttempt(a))
	}
	if latest := t.LatestAttempt(); latest != nil {
		out.StartedAt, out.CompletedAt = rfc3339OrEmpty(latest.StartedAt), rfc3339OrEmpty(latest.FinishedAt)
		out.ErrorMessage = stringOrEmpty(latest.ErrorMessage)
		out.LogS3Key, out.RunResultsUri = stringOrEmpty(latest.LogS3Key), stringOrEmpty(latest.RunResultsURI)
		out.FailureClass, out.FailureReason = stringOrEmpty(latest.FailureClass), stringOrEmpty(latest.FailureReason)
	}
	return out
}

func toProtoMedians(m runreads.Medians) *runv1.NodeMedians {
	out := &runv1.NodeMedians{
		Runs:                num.ClampInt32(m.Runs),
		Stages:              make([]*runv1.StageMedian, 0, len(m.Stages)),
		WholeMilliseconds:   toProtoMedian(m.WholeMilliseconds),
		CpuTimeMilliseconds: toProtoMedian(m.CPUTimeMilliseconds),
		MemoryPeakBytes:     toProtoMedian(m.MemoryPeakBytes),
	}
	for _, s := range m.Stages {
		out.Stages = append(out.Stages, &runv1.StageMedian{Stage: string(s.Stage), Milliseconds: toProtoMedian(&s.Milliseconds)})
	}
	return out
}

func toProtoMedian(m *runreads.Median) *runv1.Median {
	if m == nil {
		return nil
	}
	return &runv1.Median{Value: m.Value, Runs: num.ClampInt32(m.Runs)}
}

func toProtoOutage(o seeds.ViewOutage) *runv1.ViewOutage {
	return &runv1.ViewOutage{
		State:      string(o.State),
		Since:      o.Since.UTC().Format(time.RFC3339),
		SeedNodeId: string(o.SeedKey),
		RunId:      o.RunID.String(),
	}
}

// ListNodes returns one page of the node list: the nodes of the live
// release, each with its type, whether it is dormant and its run stats; a
// node that never ran has no last run. An operation the operation vocabulary
// does not declare is InvalidArgument.
func (s *Server) ListNodes(ctx context.Context, req *runv1.ListNodesRequest) (*runv1.ListNodesResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	operation, err := model.ParseOperation(req.GetOperation())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid operation: %v", err)
	}
	rows, total, err := s.reads.Nodes.ListNodes(ctx, tenantID, req.GetSearch(), req.GetProjectName(), operation, req.GetDormantOnly(),
		int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, s.internalError("ListNodes", err, "search", req.GetSearch(), "project", req.GetProjectName())
	}
	out := make([]*runv1.NodeSummary, 0, len(rows))
	for _, r := range rows {
		out = append(out, &runv1.NodeSummary{
			ProjectName:       r.ProjectName,
			SchemaName:        r.SchemaName,
			TableName:         r.TableName,
			TaskCount:         num.ClampInt32(r.RunCount),
			SuccessRatePct:    num.ClampInt32(r.SuccessRatePct),
			MedianDurationSec: num.ClampInt32(r.MedianDurationSec),
			P95DurationSec:    num.ClampInt32(r.P95DurationSec),
			FlakyRatePct:      num.ClampInt32(r.FlakyRatePct),
			LastStatus:        r.LastStatus,
			LastRunAt:         rfc3339OrEmpty(r.LastRunAt),
			Operation:         r.Operation,
			TimeoutSeconds:    num.ClampInt32(int64(r.Timeout / time.Second)),
			TimeoutDeclared:   r.TimeoutDeclared,
			NodeType:          r.NodeType,
			Dormant:           r.Dormant,
		})
	}
	return &runv1.ListNodesResponse{Nodes: out, TotalCount: num.ClampInt32(total)}, nil
}

// ListNodeNames returns the distinct table names of the nodes ListNodes lists.
func (s *Server) ListNodeNames(ctx context.Context, req *runv1.ListNodeNamesRequest) (*runv1.ListNodeNamesResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	names, err := s.reads.Nodes.ListNodeNames(ctx, tenantID, req.GetProjectName())
	if err != nil {
		return nil, s.internalError("ListNodeNames", err, "project", req.GetProjectName())
	}
	return &runv1.ListNodeNamesResponse{TableNames: names}, nil
}

// ListNodeProjects returns the distinct project names of the nodes ListNodes
// lists.
func (s *Server) ListNodeProjects(ctx context.Context, _ *runv1.ListNodeProjectsRequest) (*runv1.ListNodeProjectsResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	projects, err := s.reads.Nodes.ListNodeProjects(ctx, tenantID)
	if err != nil {
		return nil, s.internalError("ListNodeProjects", err)
	}
	return &runv1.ListNodeProjectsResponse{ProjectNames: projects}, nil
}
