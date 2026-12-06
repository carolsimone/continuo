package reports

import (
	"context"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
)

// Finish records how a task's attempt ended, by the verdict v, which
// releases its Job capacity: it reports the attempt succeeded, stopped (it
// was asked to stop because its run was cancelled, and did not succeed
// first) or failed with failureMessage, with every fact seen of it, and saves
// d. It returns the status reported; run-controller decides what follows.
func Finish(ctx context.Context, repo repository.DeploymentRepository, outboxRepo outbox.Repository, d *model.Deployment,
	v model.Verdict, failureMessage string, now time.Time) (pkgmodel.AttemptStatus, error) {
	outcome, status, message := "ok", pkgmodel.AttemptStatusSucceeded, ""
	switch {
	case v.Stopped:
		outcome, status = model.OutcomeStopped, pkgmodel.AttemptStatusStopped
	case !v.Succeeded:
		outcome, status, message = "failed", pkgmodel.AttemptStatusFailed, failureMessage
	}
	if err := d.Finish(outcome, now); err != nil {
		return "", fmt.Errorf("finish deployment %s: %w", d.ID(), err)
	}
	if err := Write(ctx, outboxRepo, d, status, message); err != nil {
		return "", err
	}
	return status, repo.Save(ctx, d)
}
