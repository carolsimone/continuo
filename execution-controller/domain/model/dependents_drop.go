package model

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// DependentsDrop is the drop, after a seed's load on a late_binding warehouse,
// of the objects an operator acknowledged: the seed's relation and the
// lowercased "<schema>.<name>" of each object.
type DependentsDrop struct {
	Schema, Table string
	Objects       []string
}

// Relation is the seed's relation the drop acts on, "<schema>.<table>".
func (d DependentsDrop) Relation() string { return d.Schema + "." + d.Table }

// FailedWith records every object of the drop as failed with why, for a drop
// that could not run.
func (d DependentsDrop) FailedWith(why string) []seedreload.Drop {
	drops := make([]seedreload.Drop, len(d.Objects))
	for i, object := range d.Objects {
		schema, name := seedreload.SplitObject(object)
		drops[i] = seedreload.Drop{Schema: schema, Name: name, Outcome: pkgmodel.DependentsDropOutcomeFailed, Error: why}
	}
	return drops
}

// DependentsDropDue returns the drop of the objects an operator acknowledged
// that the worker runs after the seed's load, judged on the
// facts the attempt settles on; ok is false when none is due. A late_binding
// engine leaves the objects that read a seed's table in place when the load
// creates the table again, so the acknowledged ones are dropped once the load
// has succeeded, as a schema_bound engine's cascade drops them inside the
// load. A drop is due for a production attempt whose dispatch carries a
// check-mode dependents check on a late_binding engine that names
// acknowledged objects, whose load succeeded and whose findings hold no drops
// yet. A load that failed drops nothing, as on a schema_bound engine, where
// the failed load's transaction rolls the cascade back.
func (d *Deployment) DependentsDropDue() (DependentsDrop, bool) {
	check := d.command.DependentsCheck
	if d.mode != ModeProduction || check == nil || check.Mode != seedreload.CheckMode ||
		!check.Family.LeavesDependents() || len(check.Acknowledged) == 0 {
		return DependentsDrop{}, false
	}
	findings := d.facts.DependentsCheck
	if findings == nil || len(findings.Drops) > 0 || !Classify(d.facts).Succeeded {
		return DependentsDrop{}, false
	}
	schema, table, ok := SeedRelation(check.Relation)
	if !ok {
		return DependentsDrop{}, false
	}
	return DependentsDrop{Schema: schema, Table: table, Objects: seedreload.NormalizeObjects(check.Acknowledged)}, true
}
