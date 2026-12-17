package handlers

import (
	"context"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

// releasingProject is the project a validation or seed-build request names,
// whose roles the leg's schema Jobs and the Jobs that run a fix's code run
// with. A request that names none, as
// a release-controller of the previous version writes during a rolling
// upgrade, takes the project of the release's newest compile, the project it
// released. A request with neither, such as a Python release's, is refused
// for good: no Job of its leg could name a login.
func releasingProject(ctx context.Context, u uow.UnitOfWork, named string, check model.ReleaseCheckKey) (string, error) {
	if named != "" {
		return named, nil
	}
	project, found, err := u.DeploymentsRepo().CompiledProject(ctx, check)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("release check %s: the request names no releasing project, and no compile of it names one: %w",
			check, pkgevents.ErrPermanent)
	}
	return project, nil
}
