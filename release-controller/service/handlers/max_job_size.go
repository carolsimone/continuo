package handlers

import (
	"context"
	"fmt"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
)

// HandleMaxJobSizeToldInput is the maximum Job size a tenant's worker told and
// when it was told.
type HandleMaxJobSizeToldInput struct {
	TenantID    string
	ToldAt      time.Time
	MaxJobSizes pkg_model.MaxJobSizes
}

// HandleMaxJobSizeTold keeps the tenant's maximum Job size for the release
// checks that follow. One told before the kept one changes nothing.
func HandleMaxJobSizeTold(ctx context.Context, d *Deps, in HandleMaxJobSizeToldInput) error {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck
	if err := u.MaxJobSizeRepo().Save(ctx, in.TenantID, in.ToldAt, in.MaxJobSizes); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// nodesOverMaxJobSize returns the nodes of r's project that ask for more than
// the project's maximum Job size. release-controller keeps no tenants: every
// release check is the default tenant's. While that tenant's worker has told no
// maximum, no node is over it.
func nodesOverMaxJobSize(ctx context.Context, u uow.UnitOfWork, r *releasecheck.Check, topo release.Topology) ([]release.NodeOverMaxJobSize, error) {
	most, known, err := u.MaxJobSizeRepo().Get(ctx, events.DefaultTenantID)
	if err != nil || !known {
		return nil, err
	}
	return release.NodesOverMaxJobSize(topo, r.ChangedProject(), most), nil
}

// rejectOverMaxJobSize ends r because the nodes of over ask for more than the
// project's maximum Job size. A candidate also emits release.rejected:v1.
func rejectOverMaxJobSize(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, over []release.NodeOverMaxJobSize, now time.Time) error {
	detail := release.FormatNodesOverMaxJobSize(over)
	failing := make([]string, len(over))
	for i, n := range over {
		failing[i] = n.UniqueID
	}
	if err := r.Fail(string(pkg_model.RejectReasonJobSizeOverMaximum), detail, failing, now); err != nil {
		return fmt.Errorf("transition to rejected: %w", err)
	}
	payload, err := d.Rejections.Encode(ports.ReleaseRejection{
		Shape:         ports.RejectionShapeMaxJobSize,
		ReleaseID:     r.ID(),
		Reason:        pkg_model.RejectReasonJobSizeOverMaximum,
		ErrorDetail:   detail,
		FailingNodes:  failing,
		Repo:          r.Repo(),
		CommitSHA:     r.CommitSHA(),
		CodeBundleURI: r.CodeBundleURI(),
	})
	if err != nil {
		return fmt.Errorf("encode rejection: %w", err)
	}
	if err := emitReleaseRejected(ctx, u, r, payload); err != nil {
		return err
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}
	if err := enqueueCheckFinished(ctx, u, r, now); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	// The parse itself succeeded; the release is rejected on what its nodes ask
	// for.
	d.Telemetry.ReleaseParseCompleted(ctx, r.ID(), true, r.StageDuration(releasecheck.StatusParsing))
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}
