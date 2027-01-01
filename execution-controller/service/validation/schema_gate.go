package validation

import (
	"context"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
)

// legEmits names the emit configuration of each leg whose rows wait for a
// candidate schema.
var legEmits = map[model.Mode]emitConfig{
	model.ModeValidation: validationEmit,
	model.ModeSeedBuild:  seedBuildEmit,
}

// OpenSchemaGate queues every row of release's leg (model.ModeValidation or
// model.ModeSeedBuild) held for its candidate schema, which now exists, as
// it would have queued without the gate.
func OpenSchemaGate(ctx context.Context, repo repository.DeploymentRepository, check model.ReleaseCheckKey, leg model.Mode, now time.Time) error {
	return eachGatedRow(ctx, repo, check, leg, func(d *model.Deployment) error { return d.OpenGate(now) })
}

// eachGatedRow changes each row of release's leg held for its candidate
// schema with change, and saves it.
func eachGatedRow(ctx context.Context, repo repository.DeploymentRepository, check model.ReleaseCheckKey, leg model.Mode,
	change func(*model.Deployment) error) error {
	rows, err := repo.ListValidationByRelease(ctx, check, leg)
	if err != nil {
		return fmt.Errorf("list the %s rows of release %s: %w", leg, check, err)
	}
	for _, d := range rows {
		if d.Status() != model.StatusGated {
			continue
		}
		if err := change(d); err != nil {
			return err
		}
		if err := repo.Save(ctx, d); err != nil {
			return fmt.Errorf("save %s: %w", d.NodeID(), err)
		}
	}
	return nil
}

// SchemaFailure is why a leg's candidate schema could not be created: the
// schema Job's message, and the reason its last try failed for.
type SchemaFailure struct {
	Message string
	Reason  pkgmodel.FailureReason
}

// FailSchemaGate ends, skipped with failure's message, every row of
// release's leg held for a candidate schema that could not be created, under
// the leg's advisory lock, and emits the leg's result: a validation leg's
// per-node rows first, then the result of the whole leg, which says the
// candidate schema was not created, and that the worker refused the recipe or
// that the Job was killed at its memory limit when it was so (failureFields),
// and carries the message, or a sentence that says the schema Job failed when it
// has none, as its error_detail.
func FailSchemaGate(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository, check model.ReleaseCheckKey, leg model.Mode, failure SchemaFailure, now time.Time) error {
	if failure.Message == "" && failure.Reason == pkgmodel.FailureReasonRecipeRefused {
		failure.Message = "the worker refused the recipe of the schema Job that creates the candidate schema"
	} else if failure.Message == "" {
		failure.Message = "the schema Job that creates the candidate schema failed with no message"
	}
	cfg, ok := legEmits[leg]
	if !ok {
		return fmt.Errorf("the %s leg waits for no candidate schema", leg)
	}
	if err := aggRepo.LockRelease(ctx, check, cfg.mode); err != nil {
		return fmt.Errorf("lock release for the failed schema gate: %w", err)
	}
	var skipped []*model.Deployment
	if err := eachGatedRow(ctx, repo, check, leg, func(d *model.Deployment) error {
		skipped = append(skipped, d)
		return d.SkipForSchema(failure.Message, now)
	}); err != nil {
		return err
	}
	if leg == model.ModeValidation {
		for _, d := range skipped {
			if err := emitPerNodeResult(ctx, outboxRepo, d.TenantID(),
				perNodeResultPayload(check.ReleaseID, d.NodeID(), d.Outcome(), "", "", "", 0, "")); err != nil {
				return err
			}
		}
	}
	return emitAggregate(ctx, repo, outboxRepo, aggRepo, cfg, check, failure, now)
}
