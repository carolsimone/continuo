package observer

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/viewprobe"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// notProbedOnOwnPath is why the views of a seed load whose Job
// execution-controller created itself are not probed: the view probe runs
// through the worker, beside the seed loads the worker runs.
const notProbedOnOwnPath = "the view probe runs only for a seed load the worker ran"

// probeViews answers the external views the dependents check of d's seed
// found outside the allowed set, settling on facts: each is not probed, since
// d's Job is one execution-controller created itself (viewprobe.Wanted
// decides whether any view needed probing).
func (o *Observer) probeViews(_ context.Context, d *model.Deployment, facts model.AttemptFacts) []seedreload.Probe {
	if viewprobe.Wanted(d, facts) == nil {
		return nil
	}
	return viewprobe.NotProbed(facts, notProbedOnOwnPath)
}
