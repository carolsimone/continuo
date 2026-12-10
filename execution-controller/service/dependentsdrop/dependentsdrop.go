// Package dependentsdrop reads what a dependents drop did to each object it
// was asked to drop, from the result block its Job printed. The drop runs,
// after a late-binding seed load succeeded, as a try the worker runs
// (workerjobs); the seed load's report waits for its answer for
// model.DependentsDropWait at most.
package dependentsdrop

import (
	"errors"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// CheckInterval is how often execution-controller looks for dependents drops
// whose answer is overdue.
const CheckInterval = 5 * time.Second

// Result is what block, the result block the drop printed (its exit record
// carries it), says the drop did to each object: each dropped object, then
// each it failed to drop, then each it skipped. A block whose reason is
// drop_failed still names the others. An error is returned when block is no
// drop result, or one that tried no object (the warehouse was not reached,
// its listing failed, the op could not run), whose message the error carries.
func Result(block string) ([]seedreload.Drop, error) {
	if strings.TrimSpace(block) == "" {
		return nil, errors.New("the drop printed no result")
	}
	p, err := validationresult.ParseWarehouseRead([]byte(block))
	if err != nil || p.Op != validationresult.OpDropDependents {
		return nil, errors.New("the drop printed no drop result")
	}
	if p.Status != "success" && p.Reason != validationresult.ReasonDropFailed {
		msg := strings.TrimSpace(p.Message)
		if msg == "" {
			msg = "the drop tried no object"
		}
		return nil, errors.New(msg)
	}
	drops := make([]seedreload.Drop, 0, len(p.Dropped)+len(p.Failed)+len(p.Skipped))
	for _, d := range p.Dropped {
		drops = append(drops, seedreload.Drop{Schema: d.Schema, Name: d.Name, Kind: d.Kind, Outcome: pkgmodel.DependentsDropOutcomeDropped})
	}
	for _, f := range p.Failed {
		drops = append(drops, seedreload.Drop{Schema: f.Schema, Name: f.Name, Kind: f.Kind, Outcome: pkgmodel.DependentsDropOutcomeFailed, Error: f.Error})
	}
	for _, s := range p.Skipped {
		schema, name := seedreload.SplitObject(strings.TrimSpace(s))
		drops = append(drops, seedreload.Drop{Schema: schema, Name: name, Outcome: pkgmodel.DependentsDropOutcomeSkipped})
	}
	return drops, nil
}
