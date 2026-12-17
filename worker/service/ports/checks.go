package ports

import (
	"context"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
)

// CheckJobs runs the check Jobs of the worker's start-up checks in its
// namespace (checks.ImagesJob, checks.WarehousePlan). A check Job is the
// worker's own, built from its settings: the attempt owner never holds one,
// and no Job the worker runs an attempt in is one.
type CheckJobs interface {
	// RunCheckJob creates the check Job r describes, under a name of its
	// own, waits until its pod ended, one of its containers cannot start, or
	// its time limits passed (checks.JobStartTimeout and checks.JobDeadline),
	// deletes it, and returns how it ended. Every container of r is in the
	// outcome, in r's order. It returns an error only when ctx ended first;
	// the Job is deleted then too.
	RunCheckJob(ctx context.Context, r recipe.Recipe) (checks.JobOutcome, error)
	// DeleteCheckJobs deletes every check Job of the worker: those a worker
	// that stopped while it ran its checks left.
	DeleteCheckJobs(ctx context.Context) error
}

// KubernetesAccess tells what Kubernetes lets the worker do in its namespace,
// and the room its namespace's ResourceQuotas leave.
type KubernetesAccess interface {
	// Allowed answers, for each of accesses, whether Kubernetes lets the
	// worker's own account do it in the worker's namespace: allowed[i]
	// answers accesses[i].
	Allowed(ctx context.Context, accesses []checks.Access) ([]bool, error)
	// Quotas returns every limit of the namespace's ResourceQuotas on pods
	// and on Jobs, with how much of each the worker's own Jobs and their pods
	// hold now.
	Quotas(ctx context.Context) ([]checks.Quota, error)
}

// StartUpChecks are the worker's start-up checks (service/startupchecks), as
// the connector reports them and the attempt owner reads them before it
// takes a Run.
type StartUpChecks interface {
	// Board returns a copy of the last result of each start-up check, and
	// whether every one of them has passed at once since the worker started.
	Board() checks.Board
	// Changed receives a value after a result changes, a check starts or
	// ends; at most one waits.
	Changed() <-chan struct{}
	// FirstRun is closed once the first run of every start-up check has
	// ended.
	FirstRun() <-chan struct{}
	// RunAgain runs every start-up check again now, or right after the run
	// going on: a person asked for it on the worker page.
	RunAgain()
}
