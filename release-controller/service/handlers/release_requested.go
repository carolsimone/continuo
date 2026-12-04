package handlers

import (
	"context"
	"fmt"

	pkgevents "github.com/carolsimone/continuo/pkg/events"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/google/uuid"
)

// emitReleaseRequested maps the assembled manifest keys onto the wire payload
// and writes the release.requested:v1 outbox row. Shared by the compile-ok path
// (dbt) and AdvanceQueue's skip-compile activation branch (python and
// ontology) so the two emission sites cannot drift. The check's images,
// assembled at activation, give each project's tag and, for a project whose
// image has one, its digest.
func emitReleaseRequested(ctx context.Context, u uow.UnitOfWork, r *releasecheck.Check, keys []release.ManifestKey) error {
	releaseID := r.ID()
	manifestKeys := make([]pkgevents.ManifestKey, len(keys))
	for i, k := range keys {
		manifestKeys[i] = pkgevents.ManifestKey{Project: k.Project, S3URI: k.S3URI, Kind: string(k.Kind)}
	}
	payload, err := pkgevents.ReleaseRequestedPayload(pkgevents.ReleaseRequested{
		ReleaseID: releaseID, ManifestKeys: manifestKeys, ImageTags: r.ImageTags(), ImageDigests: r.ImageDigests(),
	})
	if err != nil {
		return err
	}
	if err := u.OutboxRepo().Create(ctx, &pkgoutbox.Entry{
		ID:            uuid.New(),
		AggregateType: "release-controller",
		AggregateID:   AggregateIDForRelease(releaseID),
		EventType:     "release_requested",
		Payload:       payload,
		StreamName:    streams.ReleaseRequestedV1,
		Status:        "pending",
	}); err != nil {
		return fmt.Errorf("outbox insert: %w", err)
	}
	return nil
}
