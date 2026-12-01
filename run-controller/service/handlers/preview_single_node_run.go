package handlers

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// SingleNodeRunPreviewer previews single-node runs: what StartSingleNodeRun
// would create for the same input, without creating a run.
type SingleNodeRunPreviewer struct {
	handler *StartSingleNodeRunHandler
	newUoW  func() uow.UnitOfWork
}

// NewSingleNodeRunPreviewer returns a SingleNodeRunPreviewer that selects with
// planner in a unit of work from newUoW.
func NewSingleNodeRunPreviewer(planner runstart.Planner, newUoW func() uow.UnitOfWork, logger *slog.Logger) *SingleNodeRunPreviewer {
	return &SingleNodeRunPreviewer{handler: NewStartSingleNodeRunHandler(planner, logger), newUoW: newUoW}
}

// Preview returns the selection a single-node run of in would start with,
// made by StartSingleNodeRunHandler.Select in a transaction that is rolled
// back, so a preview writes nothing: no run, no task, no outbox row and no
// command record. A request the run would refuse is the same refusal. It
// takes the topology lock on the live release, as a start does, so a preview
// briefly holds off promotions and run creation.
func (p *SingleNodeRunPreviewer) Preview(ctx context.Context, in StartSingleNodeRunInput) (runstart.Selection, error) {
	u := p.newUoW()
	if err := u.Begin(ctx); err != nil {
		return runstart.Selection{}, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = u.Rollback() }()
	return p.handler.Select(ctx, u, in)
}
