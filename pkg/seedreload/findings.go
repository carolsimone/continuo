package seedreload

import "strings"

// Findings is what a dependents check of a seed's table found in the warehouse.
type Findings struct {
	// DropSemantics is how the engine treats a drop of a table that views read.
	DropSemantics string
	// Completeness says whether the dependants listed are all there are.
	Completeness string
	// Checked is true when the dependents check ran to the end.
	Checked bool
	// Dependents are the objects that depend on the seed's table.
	Dependents []Dependent
	// Drops are what the drop after a successful load on a late_binding engine
	// did to each object an operator acknowledged; empty when no drop ran.
	Drops []Drop
}

// Dependent is one object in the warehouse that depends on the seed's table.
type Dependent struct {
	Schema, Name, Kind, Owner string
	// Depth is the number of objects between the seed's table and this one.
	Depth int
	// Allowed is true when the run rebuilds the object or an operator named it.
	Allowed bool
}

// Object returns the dependant's "<schema>.<name>", lowercased.
func (d Dependent) Object() string {
	return strings.ToLower(d.Schema + "." + d.Name)
}

// DropOutcome is what the drop after a seed's load did to one object.
type DropOutcome string

const (
	// DropDropped is an object the drop removed.
	DropDropped DropOutcome = "dropped"
	// DropSkipped is an object the drop left, since the warehouse no longer
	// lists it as reading the seed's table.
	DropSkipped DropOutcome = "skipped"
	// DropFailed is an object the drop could not remove, or a drop that could
	// not run at all; Error says why.
	DropFailed DropOutcome = "failed"
)

// Drop is what the drop after a seed's load did to one object an operator
// acknowledged. A late_binding engine leaves the objects that read a table in
// place when the table is created again, so continuo drops the acknowledged
// ones itself once the load has succeeded, as a schema_bound engine's
// cascade does inside the load. Kind is empty when the warehouse no longer
// lists the object.
type Drop struct {
	Schema, Name, Kind string
	Outcome            DropOutcome
	Error              string
}

// Outside returns the dependants that are not allowed, in their order.
func (f Findings) Outside() []Dependent {
	var out []Dependent
	for _, d := range f.Dependents {
		if !d.Allowed {
			out = append(out, d)
		}
	}
	return out
}
