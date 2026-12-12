package workerreports

import (
	"context"
	"errors"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	workerintents "github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/google/uuid"
)

// ClaimEarlierAttempts claims from its tenant's worker every attempt an
// execution-controller of an earlier version started itself: a started
// deployment (starting, running or terminating) no worker holds. Each is
// claimed in a transaction of its own: it is handed to the worker as an
// attempt whose Claim the worker has not answered yet
// (model.Deployment.ClaimOnWorker, its start-by time the claim's moment, since
// that execution-controller created its Job before it), and a Claim of it is
// written, which the worker answers by adopting the attempt's Job (the Claim names it,
// model.AdoptableJobOf) and following it to its end; a terminating attempt,
// whose run was cancelled, also gets a Stop after its Claim, so the worker
// deletes the Job it adopted. Every instance is told of the intents once the
// transaction commits. An attempt of a tenant with no worker is left for a
// later pass. It returns how many attempts it claimed, and the errors of the
// attempts it could not claim, which are left for the next pass.
func (s *Service) ClaimEarlierAttempts(ctx context.Context) (int, error) {
	claimed := 0
	var skip []uuid.UUID
	var errs []error
	for {
		attempt, didClaim, err := s.claimEarlierAttempt(ctx, skip)
		switch {
		case err != nil && attempt == uuid.Nil:
			return claimed, errors.Join(append(errs, fmt.Errorf("claim the attempts no worker holds: %w", err))...)
		case attempt == uuid.Nil:
			return claimed, errors.Join(errs...)
		case err != nil:
			errs = append(errs, fmt.Errorf("claim attempt %s from its worker: %w", attempt, err))
		case didClaim:
			claimed++
		}
		skip = append(skip, attempt)
	}
}

// claimEarlierAttempt claims, in one transaction, the first started
// deployment no worker holds that skip does not name, and returns it and
// whether it was claimed; uuid.Nil when there is none.
func (s *Service) claimEarlierAttempt(ctx context.Context, skip []uuid.UUID) (uuid.UUID, bool, error) {
	attempt, claimed := uuid.Nil, false
	err := s.withTx(ctx, func(u uow.UnitOfWork) error {
		d, found, err := u.DeploymentsRepo().LockEarlierAttempt(ctx, skip)
		if err != nil || !found {
			return err
		}
		attempt = d.ID()
		intents := u.WorkerIntentsRepo()
		workerID, hasWorker, err := intents.WorkerOf(ctx, d.TenantID())
		if err != nil || !hasWorker {
			return err
		}
		if err := d.ClaimOnWorker(workerID, s.now()); err != nil {
			return err
		}
		if err := u.DeploymentsRepo().Save(ctx, d); err != nil {
			return err
		}
		id := workerconn.Identity{TenantID: d.TenantID(), WorkerID: workerID}
		if err := intents.AddClaim(ctx, id, d.ID()); err != nil {
			return err
		}
		if d.Status() == model.StatusTerminating {
			if err := intents.AddStop(ctx, id, d.ID()); err != nil {
				return err
			}
		}
		claimed = true
		s.deps.Logger.Info("An attempt an earlier execution-controller started itself is claimed from its worker",
			"deployment_id", d.ID(), "mode", d.Mode(), "job_name", d.JobName(), "status", d.Status(),
			"tenant", id.TenantID, "worker", id.WorkerID)
		u.AfterCommit(func() { workerintents.Notify(s.deps.Intents, s.deps.Logger, id, workerconn.IntentKindClaim) })
		return nil
	})
	return attempt, claimed, err
}
