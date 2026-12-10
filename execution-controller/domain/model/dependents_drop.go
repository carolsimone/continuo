package model

import "github.com/carolsimone/continuo/pkg/seedreload"

// AcknowledgedToDrop returns the objects an operator acknowledged that
// execution-controller drops itself after the seed's load, judged on facts,
// the facts the attempt settles on; nil when no drop is due. A late_binding
// engine leaves the objects that read a seed's table in place when the load
// creates the table again, so the acknowledged ones are dropped once the load
// has succeeded, as a schema_bound engine's cascade drops them inside the
// load. A drop is due for a production attempt whose dispatch carries a
// check-mode dependents check on a late_binding engine that names
// acknowledged objects, whose load succeeded and whose findings hold no drops
// yet. A load that failed drops nothing, as on a schema_bound engine, where
// the failed load's transaction rolls the cascade back.
func (d *Deployment) AcknowledgedToDrop(facts AttemptFacts) []string {
	check := d.command.DependentsCheck
	if d.mode != ModeProduction || check == nil || check.Mode != seedreload.CheckMode ||
		!check.Family.LeavesDependents() || len(check.Acknowledged) == 0 {
		return nil
	}
	if facts.DependentsCheck == nil || len(facts.DependentsCheck.Drops) > 0 || !Classify(facts).Succeeded {
		return nil
	}
	return seedreload.NormalizeObjects(check.Acknowledged)
}
