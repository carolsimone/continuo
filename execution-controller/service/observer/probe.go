package observer

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/viewprobe"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// probeViews probes the external views the dependents check of d's seed
// found outside the allowed set (viewprobe.Probe); facts are the facts d
// settles on.
func (o *Observer) probeViews(ctx context.Context, d *model.Deployment, facts model.AttemptFacts) []seedreload.Probe {
	return viewprobe.Probe(ctx, o.deps.Prober, o.deps.Logger, d, facts)
}
