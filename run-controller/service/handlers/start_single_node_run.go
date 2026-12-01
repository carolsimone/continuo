package handlers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/carolsimone/continuo/run-controller/service/uow"
	"github.com/google/uuid"
)

// ErrSourceRunNotTerminal is returned by StartSingleNodeRunHandler when the
// stale-mode source run has not yet reached a terminal state.
var ErrSourceRunNotTerminal = errors.New("source run is not in a terminal state")

// StartSingleNodeRunHandler is the use case behind the StartSingleNodeRun
// gRPC method. It creates a single-task Run, stores its task and dispatches it
// in the caller's transaction: on the live release, or, in stale mode
// (MetadataSource = release_of_run), on the source run's release, after
// validating that the source run is terminal and carries a task at the
// requested node.
type StartSingleNodeRunHandler struct {
	planner runstart.Planner
	logger  *slog.Logger
}

// NewStartSingleNodeRunHandler constructs the handler; planner plans its
// runs.
func NewStartSingleNodeRunHandler(planner runstart.Planner, logger *slog.Logger) *StartSingleNodeRunHandler {
	return &StartSingleNodeRunHandler{planner: planner, logger: logger}
}

// StartSingleNodeRunInput holds the parameters for HandleInTransaction.
// TenantID is the tenant the run is created for; its source run, in stale
// mode, is one of that tenant's runs. AcknowledgedDependents are the
// "<schema>.<name>" of the warehouse objects an operator lets a full refresh
// of a seed drop, normalized by seedreload.NormalizeObjects.
type StartSingleNodeRunInput struct {
	TenantID               string
	Target                 run.NodeID
	MetadataSource         run.MetadataSource
	Operation              model.Operation
	SourceRunID            *uuid.UUID
	Initiator              identity.Identity
	AcknowledgedDependents []string
}

// HandleInTransaction synthesises the single-task Run runID inside u's open
// transaction, which the caller commits or rolls back, and returns the run's
// schedule name. In stale mode (MetadataSource = release_of_run) it requires
// the source run to be terminal and to carry a task at the requested node. A
// selection the planner refuses (the node is not in the release or another
// project owns it, a test of a node without data tests, a full refresh of a
// type that cannot be rebuilt, a load of changed columns of a seed that sets
// +full_refresh: false (an operator's full refresh overrides the setting
// instead), acknowledged dependents on any other run, a source that names no
// release) is returned as is, and the caller rolls back.
func (h *StartSingleNodeRunHandler) HandleInTransaction(ctx context.Context, u uow.UnitOfWork, runID uuid.UUID, in StartSingleNodeRunInput) (string, error) {
	sel, err := h.Select(ctx, u, in)
	if err != nil {
		return "", err
	}
	return h.write(ctx, u, runID, in, sel)
}

// Select makes the selection of the run in asks for inside u's open
// transaction, and writes nothing: the release the run would name and the
// tasks it would start with. It refuses what HandleInTransaction refuses,
// with the same error.
func (h *StartSingleNodeRunHandler) Select(ctx context.Context, u uow.UnitOfWork, in StartSingleNodeRunInput) (runstart.Selection, error) {
	src, err := h.source(ctx, u, in)
	if err != nil {
		return runstart.Selection{}, err
	}
	return h.planner.SingleNode(ctx, u, in.TenantID, in.Target, in.Operation, src, in.AcknowledgedDependents)
}

// source returns the source run of a stale-mode request, after checking it
// is terminal and carries a task at the requested node; a request on the live
// release has none.
func (h *StartSingleNodeRunHandler) source(ctx context.Context, u uow.UnitOfWork, in StartSingleNodeRunInput) (*run.Run, error) {
	if in.MetadataSource != run.MetadataSourceReleaseOfRun {
		return nil, nil
	}
	if in.SourceRunID == nil {
		return nil, fmt.Errorf("source_run_id required when metadata_source=release_of_run")
	}
	src, err := u.Run().GetRun(ctx, in.TenantID, *in.SourceRunID)
	if err != nil {
		return nil, fmt.Errorf("get source: %w", err)
	}
	if !src.IsTerminal() {
		return nil, ErrSourceRunNotTerminal
	}
	ok, err := src.HasTaskAt(ctx, u.TaskCollection(src.TenantID()), in.Target)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, run.ErrTaskNotFound
	}
	return src, nil
}

// write creates the Run runID of sel, named single-node-run- and the first
// eight hex digits of its id, stores its tasks and dispatches the ready ones,
// inside u's open transaction. It returns the run's schedule name.
func (h *StartSingleNodeRunHandler) write(ctx context.Context, u uow.UnitOfWork, runID uuid.UUID, in StartSingleNodeRunInput, sel runstart.Selection) (string, error) {
	scheduleName := "single-node-run-" + strings.ReplaceAll(runID.String(), "-", "")[:8]
	newRun, err := run.NewSingleNodeRun(in.TenantID, runID, scheduleName, in.Operation, in.SourceRunID, in.Initiator.UserID, sel.Stamp, u.Clock().Now())
	if err != nil {
		return "", err
	}
	if err := u.Run().SaveRun(ctx, newRun); err != nil {
		return "", fmt.Errorf("save: %w", err)
	}
	if err := h.planner.Start(ctx, u, newRun, sel, uuid.Nil); err != nil {
		return "", err
	}
	u.AfterCommit(func() {
		h.logger.Info("Single-node run started", "tenant_id", in.TenantID, "new_run_id", runID, "schedule_name", scheduleName, "target", in.Target,
			"release_id", sel.Stamp.ReleaseID)
	})
	return scheduleName, nil
}
