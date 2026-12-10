package runservice

import (
	"context"
	"errors"
	"strings"
	"unicode"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/pkg/num"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/commandrequest"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/carolsimone/continuo/run-controller/service/commands"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
)

// StartRun starts a run of the request's tenant's schedule, once per
// request id.
func (s *Server) StartRun(ctx context.Context, req *runv1.StartRunRequest) (*runv1.StartRunResponse, error) {
	tenantID, requestID, err := commandScope(ctx, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	if req.GetScheduleName() == "" {
		return nil, status.Error(codes.InvalidArgument, "schedule_name is required")
	}
	operation, err := model.ParseOperation(req.GetOperation())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid operation: %v", err)
	}
	if operation.IsSingleNodeOnly() {
		return nil, status.Errorf(codes.InvalidArgument, "operation %q targets a single node; use StartSingleNodeRun", operation)
	}
	res, err := s.commands.StartRun(ctx, svchandlers.StartRunCommand{
		TenantID: tenantID, RequestID: requestID, ScheduleName: req.GetScheduleName(),
		Operation: operation, Initiator: identity.FromContext(ctx),
	})
	if err != nil {
		return nil, s.commandError("StartRun", err, "schedule_name", req.GetScheduleName())
	}
	return &runv1.StartRunResponse{RunId: res.RunID.String()}, nil
}

// StartRerun reruns a failed or cancelled run of the request's tenant, once
// per request id.
func (s *Server) StartRerun(ctx context.Context, req *runv1.StartRerunRequest) (*runv1.StartRerunResponse, error) {
	tenantID, requestID, err := commandScope(ctx, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	sourceID, err := parseUUID("source_run_id", req.GetSourceRunId())
	if err != nil {
		return nil, err
	}
	res, err := s.commands.StartRerun(ctx, svchandlers.StartRerunCommand{
		TenantID: tenantID, RequestID: requestID, SourceRunID: sourceID, Initiator: identity.FromContext(ctx),
	})
	if err != nil {
		return nil, s.commandError("StartRerun", err, "source_run_id", sourceID)
	}
	return &runv1.StartRerunResponse{RunId: res.RunID.String(), ScheduleName: res.ScheduleName}, nil
}

// StartRebase rebases a failed or cancelled run of the request's tenant onto
// the live release, once per request id.
func (s *Server) StartRebase(ctx context.Context, req *runv1.StartRebaseRequest) (*runv1.StartRebaseResponse, error) {
	tenantID, requestID, err := commandScope(ctx, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	sourceID, err := parseUUID("source_run_id", req.GetSourceRunId())
	if err != nil {
		return nil, err
	}
	res, err := s.commands.StartRebase(ctx, svchandlers.StartRebaseCommand{
		RequestID: requestID,
		StartRebaseInput: svchandlers.StartRebaseInput{
			TenantID: tenantID, SourceRunID: sourceID, IncludeChangedUpstream: req.GetIncludeChangedUpstream(),
			ExpectedReleaseID: req.GetExpectedReleaseId(), Initiator: identity.FromContext(ctx),
		},
	})
	if err != nil {
		return nil, s.commandError("StartRebase", err, "source_run_id", sourceID)
	}
	return &runv1.StartRebaseResponse{RunId: res.RunID.String(), ScheduleName: res.ScheduleName}, nil
}

// StartSingleNodeRun runs one node of the request's tenant, once per
// request id.
func (s *Server) StartSingleNodeRun(ctx context.Context, req *runv1.StartSingleNodeRunRequest) (*runv1.StartSingleNodeRunResponse, error) {
	tenantID, requestID, err := commandScope(ctx, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	in, err := singleNodeInput(ctx, tenantID, singleNodeRequest{
		project: req.GetProjectName(), schema: req.GetSchemaName(), table: req.GetTableName(),
		metadataSource: req.GetMetadataSource(), sourceRunID: req.GetSourceRunId(), operation: req.GetOperation(),
		acknowledged: req.GetAcknowledgedDependents(),
	})
	if err != nil {
		return nil, err
	}
	res, err := s.commands.StartSingleNodeRun(ctx, svchandlers.StartSingleNodeRunCommand{RequestID: requestID, StartSingleNodeRunInput: in})
	if err != nil {
		return nil, s.commandError("StartSingleNodeRun", err, "target", in.Target)
	}
	return &runv1.StartSingleNodeRunResponse{RunId: res.RunID.String(), ScheduleName: res.ScheduleName}, nil
}

// PreviewSingleNodeRun reports the run StartSingleNodeRun would create for
// the same request, without creating it. A request the start refuses before
// it plans is refused the same way; a refusal of the run itself is answered in
// the response's refusal, with the code and message the start answers.
func (s *Server) PreviewSingleNodeRun(ctx context.Context, req *runv1.PreviewSingleNodeRunRequest) (*runv1.PreviewSingleNodeRunResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	in, err := singleNodeInput(ctx, tenantID, singleNodeRequest{
		project: req.GetProjectName(), schema: req.GetSchemaName(), table: req.GetTableName(),
		metadataSource: req.GetMetadataSource(), sourceRunID: req.GetSourceRunId(), operation: req.GetOperation(),
		acknowledged: req.GetAcknowledgedDependents(),
	})
	if err != nil {
		return nil, err
	}
	sel, err := s.reads.SingleNodeRuns.Preview(ctx, in)
	resp := &runv1.PreviewSingleNodeRunResponse{
		ReleaseId: sel.Stamp.ReleaseID, PromotionSeq: sel.Stamp.PromotionSeq, Operation: operationName(in.Operation),
	}
	if err != nil {
		// A caller that went away (a dialog closed while its plan loads) or ran
		// out of time ends the preview with its context's code, logged as no
		// failure of run-controller.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, status.FromContextError(ctxErr).Err()
		}
		st := status.Convert(s.commandError("PreviewSingleNodeRun", err, "target", in.Target))
		if st.Code() == codes.Internal {
			return nil, st.Err()
		}
		resp.Refusal = &runv1.SingleNodeRunRefusal{Code: codeName(st.Code()), Message: st.Message()}
		return resp, nil
	}
	resp.Tasks = make([]*runv1.PlannedTask, 0, len(sel.Plan.Tasks))
	for _, t := range sel.Plan.Tasks {
		resp.Tasks = append(resp.Tasks, toProtoPlannedTask(sel.Graph, t, in.Operation))
		if t.DependentsCheck != nil && resp.DropSemantics == "" {
			resp.DropSemantics = string(t.DependentsCheck.Family)
			resp.ReplacesSeedTable = seedLoadMacro(sel.SeedReloads, t.Key)
		}
	}
	for _, b := range sel.RefreshOnSchedule() {
		resp.RefreshOnSchedule = append(resp.RefreshOnSchedule, &runv1.ScheduledNode{
			NodeKey: b.Key, ScheduleName: b.Schedule, Materialized: b.Materialized,
		})
	}
	return resp, nil
}

// seedLoadMacro reports whether the load of seed, among reloads, runs
// continuo's seed load macro, which replaces its table in one commit instead
// of dropping it.
func seedLoadMacro(reloads []runplan.SeedReload, seed topology.NodeKey) bool {
	for _, r := range reloads {
		if r.Seed == seed {
			return r.Plan.SeedLoadMacro
		}
	}
	return false
}

// codeName is c's canonical gRPC name, as the status code list writes it:
// NotFound is NOT_FOUND. OK and Canceled, whose canonical names are not their
// Go names split at each capital, are named outright.
func codeName(c codes.Code) string {
	switch c {
	case codes.OK:
		return "OK"
	case codes.Canceled:
		return "CANCELLED"
	}
	var b strings.Builder
	for i, r := range c.String() {
		if i > 0 && unicode.IsUpper(r) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}

// singleNodeRequest is the part a StartSingleNodeRunRequest and a
// PreviewSingleNodeRunRequest share.
type singleNodeRequest struct {
	project, schema, table, metadataSource, sourceRunID, operation string
	acknowledged                                                   []string
}

// singleNodeInput parses req as the single-node run of tenantID it asks for,
// for the identity on ctx. A request it cannot parse is InvalidArgument.
func singleNodeInput(ctx context.Context, tenantID string, req singleNodeRequest) (svchandlers.StartSingleNodeRunInput, error) {
	if req.project == "" || req.schema == "" || req.table == "" {
		return svchandlers.StartSingleNodeRunInput{}, status.Error(codes.InvalidArgument, "project_name, schema_name and table_name are required")
	}
	var sourceID *uuid.UUID
	switch run.MetadataSource(req.metadataSource) {
	case run.MetadataSourceLatest:
		if req.sourceRunID != "" {
			return svchandlers.StartSingleNodeRunInput{}, status.Error(codes.InvalidArgument, "source_run_id must be empty when metadata_source is 'latest'")
		}
	case run.MetadataSourceReleaseOfRun:
		id, err := parseUUID("source_run_id", req.sourceRunID)
		if err != nil {
			return svchandlers.StartSingleNodeRunInput{}, err
		}
		sourceID = &id
	default:
		return svchandlers.StartSingleNodeRunInput{}, status.Errorf(codes.InvalidArgument, "metadata_source must be 'latest' or 'release_of_run', got %q", req.metadataSource)
	}
	operation, err := model.ParseOperation(req.operation)
	if err != nil {
		return svchandlers.StartSingleNodeRunInput{}, status.Errorf(codes.InvalidArgument, "invalid operation: %v", err)
	}
	return svchandlers.StartSingleNodeRunInput{
		TenantID: tenantID, Target: run.NodeID{ProjectName: req.project, SchemaName: req.schema, TableName: req.table},
		MetadataSource: run.MetadataSource(req.metadataSource), Operation: operation, SourceRunID: sourceID,
		Initiator: identity.FromContext(ctx), AcknowledgedDependents: seedreload.NormalizeObjects(req.acknowledged),
	}, nil
}

// toProtoPlannedTask is t, a task of a run with operation runOp whose nodes g
// holds, as the run would store it: its own operation, else the run's.
func toProtoPlannedTask(g topology.Graph, t runplan.PlannedTask, runOp model.Operation) *runv1.PlannedTask {
	n, _ := g.Node(t.Key)
	op := runOp
	if t.Operation != nil {
		op = *t.Operation
	}
	out := &runv1.PlannedTask{
		ProjectName: n.ProjectName, SchemaName: n.SchemaName, TableName: n.TableName, NodeType: n.NodeType,
		Operation: operationName(op), PlanReason: t.Reason, RebuildSeedKey: string(t.RebuildOf),
		OverridesFullRefreshSetting: t.OverridesFullRefreshSetting,
	}
	if t.DependentsCheck != nil {
		out.DependentsCheckMode = string(t.DependentsCheck.Mode)
	}
	return out
}

// PreviewRebase reports what StartRebase would run for the same source and
// option on the live release, without creating a run. It is a read: it takes
// no request id and stores nothing.
func (s *Server) PreviewRebase(ctx context.Context, req *runv1.PreviewRebaseRequest) (*runv1.PreviewRebaseResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	sourceID, err := parseUUID("source_run_id", req.GetSourceRunId())
	if err != nil {
		return nil, err
	}
	got, err := s.reads.Rebases.Preview(ctx, tenantID, sourceID, req.GetIncludeChangedUpstream())
	if err != nil {
		return nil, s.commandError("PreviewRebase", err, "source_run_id", sourceID)
	}
	pv := got.Preview
	resp := &runv1.PreviewRebaseResponse{
		ReleaseId:       got.Release.ReleaseID,
		PromotionSeq:    got.Release.PromotionSeq,
		TotalNodes:      num.ClampInt32(pv.Total()),
		WillRun:         num.ClampInt32(pv.WillRun()),
		FailedOrSkipped: num.ClampInt32(pv.FailedOrSkipped),
		NewNodes:        num.ClampInt32(pv.New),
		ChangedUpstream: num.ClampInt32(pv.ChangedUpstream),
		Downstream:      num.ClampInt32(pv.Downstream),
		Inherited:       num.ClampInt32(pv.Inherited),
		ChangedNodes:    make([]*runv1.ChangedUpstreamNode, 0, len(got.Changed)),
	}
	for _, c := range got.Changed {
		resp.ChangedNodes = append(resp.ChangedNodes, &runv1.ChangedUpstreamNode{
			ProjectName:        c.ProjectName,
			SchemaName:         c.SchemaName,
			TableName:          c.TableName,
			Downstream:         num.ClampInt32(c.Downstream),
			LastSuccessSeconds: c.LastSuccess.Seconds(),
		})
	}
	return resp, nil
}

// CancelRun cancels a run of the request's tenant and answers with the run as
// the cancel left it. A run that is already cancelling or cancelled is
// answered as it is.
func (s *Server) CancelRun(ctx context.Context, req *runv1.CancelRunRequest) (*runv1.RunResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	runID, err := parseUUID("run_id", req.GetRunId())
	if err != nil {
		return nil, err
	}
	id, err := s.commands.CancelRun(ctx, svchandlers.CancelRunCommand{
		TenantID: tenantID, RunID: runID,
		CancelledBy: cancelledBy(ctx, req.GetCancelledBy()), CancellationReason: req.GetCancellationReason(),
	})
	if errors.Is(err, repository.ErrRunNotFound) {
		return nil, status.Error(codes.NotFound, "run not found")
	}
	if err != nil {
		return nil, s.commandError("CancelRun", err, "run_id", runID)
	}
	detail, err := s.reads.Runs.GetRun(ctx, tenantID, id)
	if err != nil {
		return nil, s.internalError("CancelRun", err, "run_id", runID)
	}
	return &runv1.RunResponse{Run: toProtoRun(detail)}, nil
}

// CancelActiveRun cancels the active run of the request's tenant's schedule,
// once per request id, and answers with its id.
func (s *Server) CancelActiveRun(ctx context.Context, req *runv1.CancelActiveRunRequest) (*runv1.CancelActiveRunResponse, error) {
	tenantID, requestID, err := commandScope(ctx, req.GetRequestId())
	if err != nil {
		return nil, err
	}
	if req.GetScheduleName() == "" {
		return nil, status.Error(codes.InvalidArgument, "schedule_name is required")
	}
	res, err := s.commands.CancelActiveRun(ctx, svchandlers.CancelActiveRunCommand{
		TenantID: tenantID, RequestID: requestID, ScheduleName: req.GetScheduleName(),
		CancelledBy: cancelledBy(ctx, req.GetCancelledBy()), CancellationReason: req.GetCancellationReason(),
	})
	if err != nil {
		return nil, s.commandError("CancelActiveRun", err, "schedule_name", req.GetScheduleName())
	}
	return &runv1.CancelActiveRunResponse{RunId: res.RunID.String()}, nil
}

// commandScope returns the tenant a command acts for and its request id; a
// request with no tenant is Internal and an empty or malformed request id is
// InvalidArgument.
func commandScope(ctx context.Context, rawRequestID string) (string, uuid.UUID, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return "", uuid.Nil, err
	}
	requestID, err := parseUUID("request_id", rawRequestID)
	if err != nil {
		return "", uuid.Nil, err
	}
	return tenantID, requestID, nil
}

// cancelledBy is who a cancel records as cancelling: the authenticated user
// the request's identity names, else the request's own cancelled_by, else the
// system sentinel.
func cancelledBy(ctx context.Context, requested string) string {
	id := identity.FromContext(ctx)
	if !id.IsSystem() {
		return id.UserID
	}
	if requested != "" {
		return requested
	}
	return identity.SystemUserID
}

// commandError maps the error of a command to the status the RPC returns.
//
//   - A request id reused with other parameters is AlreadyExists.
//   - A request id whose claim keeps being lost to calls that roll back is
//     Aborted: the conflict is with concurrent calls of the same request, and
//     the caller may send it again with the same id.
//   - A command that acted on another run than it claimed is Internal: it is
//     a defect in run-controller, and nothing it wrote was kept.
//   - A run, schedule, node or task that does not exist is NotFound; a full
//     refresh of a node type that cannot be rebuilt, a run of an
//     unknown-external node, a single-node run that loads changed columns of a
//     seed that sets +full_refresh: false (a full refresh overrides the
//     setting instead), acknowledged dependents on a run that is not
//     a full refresh of a dbt seed, and a schedule name longer than a run
//     carries are InvalidArgument; a live release other than the one the
//     caller previewed, and every other refusal of the run's selection or
//     its source, is FailedPrecondition.
//
// Anything else is logged and Internal.
func (s *Server) commandError(rpc string, err error, attrs ...any) error {
	switch {
	case errors.Is(err, commandrequest.ErrReused):
		return status.Error(codes.AlreadyExists, commandrequest.ErrReused.Error())
	case errors.Is(err, commands.ErrClaimContended):
		return status.Errorf(codes.Aborted, "%s: %v", rpc, err)
	case errors.Is(err, commands.ErrWrongRun):
		return s.internalError(rpc, err, attrs...)
	case errors.Is(err, runstart.ErrLiveReleaseMoved):
		return status.Error(codes.FailedPrecondition, runstart.ErrLiveReleaseMoved.Error())
	case errors.Is(err, repository.ErrRunNotFound):
		return status.Error(codes.NotFound, "source run not found")
	case errors.Is(err, run.ErrTaskNotFound):
		return status.Error(codes.NotFound, "source run does not have a task matching the identity")
	case errors.Is(err, run.ErrScheduleNotFound),
		errors.Is(err, runplan.ErrTargetNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, runplan.ErrFullRefreshUnsupported),
		errors.Is(err, runplan.ErrExternalNode),
		errors.Is(err, runplan.ErrSeedFullRefreshDisabled),
		errors.Is(err, runplan.ErrAcknowledgementNotAllowed),
		errors.Is(err, run.ErrScheduleNameTooLong):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, run.ErrScheduleHasActiveRun),
		errors.Is(err, run.ErrAlreadyTerminal),
		errors.Is(err, run.ErrSourceMustBeTerminallyFailedOrCancelled),
		errors.Is(err, run.ErrNothingToRerun),
		errors.Is(err, run.ErrNothingToRebase),
		errors.Is(err, runplan.ErrEmptySelection),
		errors.Is(err, runplan.ErrNoTests),
		errors.Is(err, runplan.ErrRerunOfTestUnsupported),
		errors.Is(err, runplan.ErrInvalidNodeType),
		errors.Is(err, runplan.ErrNothingToRerun),
		errors.Is(err, runstart.ErrSourceHasNoRelease),
		errors.Is(err, svchandlers.ErrSourceRunNotTerminal),
		errors.Is(err, svchandlers.ErrNoActiveRun):
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return s.internalError(rpc, err, attrs...)
}
