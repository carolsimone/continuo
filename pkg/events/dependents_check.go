package events

import (
	"encoding/json"
	"slices"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

// DependentsCheck is the check a seed task's dispatch asks for: execution-controller
// runs it in the pod, before the seed's load, against Relation. Mode is check or
// report, EngineFamily the install's warehouse family, Allowed the relations of
// the views the run rebuilds and Acknowledged the objects an operator named. Both
// lists marshal as arrays, `[]` when empty or nil.
type DependentsCheck struct {
	Mode         string   `json:"mode"`
	EngineFamily string   `json:"engine_family"`
	Relation     string   `json:"relation"`
	Allowed      []string `json:"allowed"`
	Acknowledged []string `json:"acknowledged"`
}

// MarshalJSON renders an absent list as `[]`, never `null`.
func (p DependentsCheck) MarshalJSON() ([]byte, error) {
	type plain DependentsCheck
	if p.Allowed == nil {
		p.Allowed = []string{}
	}
	if p.Acknowledged == nil {
		p.Acknowledged = []string{}
	}
	return json.Marshal(plain(p))
}

// DependentsCheckOf renders p for the wire; nil in, nil out.
func DependentsCheckOf(p *seedreload.DependentsCheck) *DependentsCheck {
	if p == nil {
		return nil
	}
	return &DependentsCheck{
		Mode:         string(p.Mode),
		EngineFamily: string(p.Family),
		Relation:     p.Relation,
		Allowed:      p.Allowed,
		Acknowledged: p.Acknowledged,
	}
}

// ToDomain is the dependents check spec the entry carries; nil in, nil out.
func (p *DependentsCheck) ToDomain() *seedreload.DependentsCheck {
	if p == nil {
		return nil
	}
	return &seedreload.DependentsCheck{
		Mode:         seedreload.DependentsCheckMode(p.Mode),
		Family:       warehouse.Family(p.EngineFamily),
		Relation:     p.Relation,
		Allowed:      slices.Clone(p.Allowed),
		Acknowledged: slices.Clone(p.Acknowledged),
	}
}

// DependentsCheckFindings is what a seed's dependents check found in the warehouse, as
// the seed task's final report carries it. Drops are what the drop after a
// successful load on a late_binding engine did to each object an operator
// acknowledged, left out when no drop ran.
type DependentsCheckFindings struct {
	DropSemantics string            `json:"drop_semantics"`
	Completeness  string            `json:"completeness"`
	Checked       bool              `json:"checked"`
	Dependents    []DependentObject `json:"dependents"`
	Drops         []DependentDrop   `json:"drops,omitempty"`
}

// DependentObject is one object in the warehouse that depends on the seed's table.
type DependentObject struct {
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Owner   string `json:"owner"`
	Depth   int    `json:"depth"`
	Allowed bool   `json:"allowed"`
}

// DependentDrop is what the drop after the seed's load did to one acknowledged
// object: outcome dropped, skipped or failed, with the error of a failure.
type DependentDrop struct {
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
}

// MarshalJSON renders absent dependents as `[]`, never `null`; drops are left
// out when there are none.
func (f DependentsCheckFindings) MarshalJSON() ([]byte, error) {
	type plain DependentsCheckFindings
	if f.Dependents == nil {
		f.Dependents = []DependentObject{}
	}
	return json.Marshal(plain(f))
}

// DependentsCheckFindingsOf renders f for the wire; nil in, nil out.
func DependentsCheckFindingsOf(f *seedreload.Findings) *DependentsCheckFindings {
	if f == nil {
		return nil
	}
	out := &DependentsCheckFindings{
		DropSemantics: f.DropSemantics,
		Completeness:  f.Completeness,
		Checked:       f.Checked,
	}
	for _, d := range f.Dependents {
		out.Dependents = append(out.Dependents, DependentObject(d))
	}
	for _, d := range f.Drops {
		out.Drops = append(out.Drops, DependentDrop{Schema: d.Schema, Name: d.Name, Kind: d.Kind, Outcome: string(d.Outcome), Error: d.Error})
	}
	return out
}

// ToDomain is the findings the report carries; nil in, nil out.
func (f *DependentsCheckFindings) ToDomain() *seedreload.Findings {
	if f == nil {
		return nil
	}
	out := &seedreload.Findings{
		DropSemantics: f.DropSemantics,
		Completeness:  f.Completeness,
		Checked:       f.Checked,
	}
	for _, d := range f.Dependents {
		out.Dependents = append(out.Dependents, seedreload.Dependent(d))
	}
	for _, d := range f.Drops {
		out.Drops = append(out.Drops, seedreload.Drop{Schema: d.Schema, Name: d.Name, Kind: d.Kind, Outcome: pkgmodel.DependentsDropOutcome(d.Outcome), Error: d.Error})
	}
	return out
}
