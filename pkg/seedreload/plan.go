package seedreload

import (
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

const (
	materializedView = "materialized_view"
	view             = "view"
	ephemeral        = "ephemeral"
)

// Request is one load of a seed to plan.
type Request struct {
	Seed   Node
	Family warehouse.Family
	// Engine is the WAREHOUSE_ENGINE name. It names the engine in reasons, and
	// pkg/warehouse says from it whether the seed's load runs continuo's seed
	// load macro.
	Engine  string
	Change  Change
	Trigger Trigger
	// Unvalidated is true when the seed's release skipped validation.
	Unvalidated bool
}

// Load is what the seed's own task does.
type Load struct {
	// Operation is the operation of the seed's task; an empty one is the run's operation.
	Operation model.Operation
	// DropsTable is true when the load is a full refresh, which creates the
	// seed's table again and may change its column types: dbt drops it and
	// creates it again (postgres, duckdb), or the seed load macro replaces it
	// in one commit (trino). Either way the views below the seed may break.
	DropsTable bool
	// Refusal is set when no command can apply the load: the seed never starts.
	Refusal model.FailureReason
	Reason  string
	// OverridesFullRefreshSetting is true when an operator's full refresh
	// creates again the table of a seed whose +full_refresh: false keeps it on
	// every other load. The seed's task runs the plain seed command, and its
	// pod makes dbt create the table again for that one task
	// (execution-controller's full refresh macro): dbt drops it and creates it
	// again, or, where the seed load macro runs, the macro replaces it.
	OverridesFullRefreshSetting bool
}

// Rebuild is a node the run rebuilds because one of its tasks creates the table
// above it again: the load of a seed, or the run of a Python node that replaces
// its table.
type Rebuild struct {
	Key, Materialized, Schedule, Relation string
	// Operation is the operation of the rebuild's task; an empty one is the run's operation.
	Operation model.Operation
	Reason    string
}

// Boundary is a node below the seed that no rebuild covers, so it refreshes on
// its own schedule. Materialized is the node type when the node has none.
type Boundary struct {
	Key, Materialized, Schedule string
}

// Plan is the decision for one load of a seed.
type Plan struct {
	Seed   Node
	Family warehouse.Family
	// SeedLoadMacro is true when the seed's load runs continuo's seed load
	// macro, which replaces its table in one commit and never drops it
	// (pkg/warehouse.SeedLoadMacro of the request's engine). Where it is
	// false, a load that creates the table again drops it first.
	SeedLoadMacro bool
	Load          Load
	// Rebuilds are the views to rebuild, each after the rebuilds it reads.
	Rebuilds []Rebuild
	// RefreshOnSchedule are the nodes the walk stopped at, sorted by key.
	RefreshOnSchedule []Boundary
}

// PlanSeed decides the load of req.Seed and, when it creates the seed's table
// again, walks down the graph to find the views to rebuild.
func PlanSeed(req Request, g Graph) Plan {
	macro := seedLoadMacro(req.Engine)
	p := Plan{Seed: req.Seed, Family: req.Family, SeedLoadMacro: macro, Load: planLoad(req, macro)}
	if !p.Load.DropsTable || p.Load.Refusal != "" {
		return p
	}
	p.Rebuilds, p.RefreshOnSchedule = walk(newTable{
		key: req.Seed.Key, task: "the load of " + req.Seed.Key, family: req.Family, engine: req.Engine,
	}, g)
	return p
}

// RebuildsBelow walks down the graph from node, a Python node whose run
// replaces its table, and returns the views that run rebuilds, each after the
// rebuilds it reads. A seed's load that creates its table again rebuilds the
// same ones by the same walk. family and engine are the install's.
func RebuildsBelow(node Node, family warehouse.Family, engine string, g Graph) []Rebuild {
	rebuilds, _ := walk(newTable{key: node.Key, task: "the run of " + node.Key, family: family, engine: engine}, g)
	return rebuilds
}

// newTable is a table one task of a run creates again: the node that writes it,
// that task as a rebuild's reason names it, and the install's warehouse.
type newTable struct {
	key, task string
	family    warehouse.Family
	engine    string
}

// planLoad applies the load rules, which are the same on every engine:
// whether the load creates the table again, which operation the seed's task
// runs, whether the task overrides the seed's full refresh setting and whether
// the load is refused. A plain load keeps the table and its column types on
// every engine (on Postgres and DuckDB dbt truncates it, on Trino continuo-dbt's
// seed load macro replaces its rows in one commit), so it plans nothing below
// the seed.
// A full refresh creates the table again and may change its column types: an
// operator's full refresh, +full_refresh: true, or a column change. An
// operator's full refresh of a seed whose +full_refresh is false overrides the
// setting for that one run; an automatic load never does, so a column change
// of such a seed is refused. A full refresh or a column change of a seed that
// leaves the setting unset runs the full_refresh operation. macro says whether
// the engine's seed load runs continuo's seed load macro, which only the
// reason of an override names.
func planLoad(req Request, macro bool) Load {
	operator := req.Trigger == TriggerFullRefresh
	columns := req.Change == ChangeColumns
	var lead string
	switch {
	case operator:
		lead = "full refresh requested by an operator"
	case columns:
		lead = "columns changed"
	}
	join := func(parts ...string) string {
		var kept []string
		for _, s := range parts {
			if s != "" {
				kept = append(kept, s)
			}
		}
		return strings.Join(kept, "; ")
	}

	wantsFull := operator || columns
	switch setting := req.Seed.FullRefresh; {
	case setting != nil && !*setting && operator:
		return Load{Operation: model.OperationRun, DropsTable: true, OverridesFullRefreshSetting: true,
			Reason: join(lead, overriddenReason(macro))}
	case setting != nil && !*setting && columns:
		return Load{Operation: model.OperationFullRefresh, Refusal: model.FailureReasonSeedFullRefreshDisabled,
			Reason: join(lead, "+full_refresh: false keeps the table, so no command can apply the change")}
	}

	const recreates = "+full_refresh: true re-creates the table on every load"
	switch setting := req.Seed.FullRefresh; {
	case setting != nil && *setting && !wantsFull:
		return Load{Operation: model.OperationRun, DropsTable: true, Reason: recreates}
	case setting != nil && *setting:
		return Load{Operation: model.OperationRun, DropsTable: true, Reason: join(lead, recreates, unvalidated(req))}
	case !wantsFull:
		return Load{Operation: model.OperationRun}
	default:
		return Load{Operation: model.OperationFullRefresh, DropsTable: true, Reason: join(lead, unvalidated(req))}
	}
}

// overriddenReason says that an operator's full refresh overrides
// +full_refresh: false and how the engine creates the table again: the seed
// load macro replaces it in one commit where macro is true, and dbt drops it
// and creates it again elsewhere.
func overriddenReason(macro bool) string {
	if macro {
		return "+full_refresh: false is overridden for this run, so the table is created again"
	}
	return "+full_refresh: false is overridden for this run, so the table is dropped and created again"
}

// seedLoadMacro reports whether a seed's load on engine runs continuo's seed
// load macro. An engine pkg/warehouse does not support has none: every
// component that plans a seed load refuses to start on one.
func seedLoadMacro(engine string) bool {
	macro, _ := warehouse.SeedLoadMacro(engine)
	return macro
}

// unvalidated is the notice that ends the reason of a column change whose
// release skipped validation.
func unvalidated(req Request) string {
	if req.Unvalidated && req.Change == ChangeColumns && req.Trigger == TriggerLoad {
		return "unvalidated: its release skipped validation"
	}
	return ""
}

// walk goes down from the node of t. A view or materialized view is a rebuild and
// the walk goes on below it, an ephemeral node is walked through without a
// rebuild, a dbt test ends the walk and builds no relation, and any other node
// is a boundary where the walk stops.
func walk(t newTable, g Graph) ([]Rebuild, []Boundary) {
	rebuilds := map[string]Node{}
	boundaries := []Boundary{}
	visited := map[string]bool{t.key: true}
	queue := slices.Clone(g.Downstreams(t.key))
	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]
		if visited[key] {
			continue
		}
		visited[key] = true
		n, ok := g.Node(key)
		if !ok {
			continue
		}
		switch n.Materialized {
		case view, materializedView:
			rebuilds[key] = n
		case ephemeral:
		default:
			if n.NodeType == string(model.NodeTypeDbtTest) {
				continue
			}
			materialized := n.Materialized
			if materialized == "" {
				materialized = n.NodeType
			}
			boundaries = append(boundaries, Boundary{Key: n.Key, Materialized: materialized, Schedule: n.Schedule})
			continue
		}
		queue = append(queue, g.Downstreams(key)...)
	}
	slices.SortFunc(boundaries, func(a, b Boundary) int { return strings.Compare(a.Key, b.Key) })

	ordered := orderRebuilds(rebuilds, g)
	out := make([]Rebuild, 0, len(ordered))
	for _, key := range ordered {
		n := rebuilds[key]
		out = append(out, Rebuild{
			Key:          n.Key,
			Materialized: n.Materialized,
			Schedule:     n.Schedule,
			Relation:     n.Relation,
			Operation:    rebuildOperation(n, t.family),
			Reason:       rebuildReason(t, throughOf(key, rebuilds, g)),
		})
	}
	return out, boundaries
}

// rebuildOperation is run for a view and, for a materialized view, a full
// refresh where a plain run does not reload it (late_binding engines).
func rebuildOperation(n Node, family warehouse.Family) model.Operation {
	if n.Materialized == materializedView && family == warehouse.LateBinding {
		return model.OperationFullRefresh
	}
	return model.OperationRun
}

func rebuildReason(t newTable, through string) string {
	var reason string
	if t.family == warehouse.LateBinding {
		reason = "rebuild: may be stale on " + warehouse.DisplayName(t.engine) + " after " + t.task
	} else {
		reason = "rebuild: dropped by " + t.task
	}
	if through != "" {
		reason += ", through " + through
	}
	return reason
}

// throughOf is the smallest-key upstream of key that is itself a rebuild.
func throughOf(key string, rebuilds map[string]Node, g Graph) string {
	for _, up := range g.Upstreams(key) {
		if _, ok := rebuilds[up]; ok {
			return up
		}
	}
	return ""
}

// orderRebuilds orders the rebuilds by Kahn's algorithm over the edges among
// them, taking the smallest key first.
func orderRebuilds(rebuilds map[string]Node, g Graph) []string {
	waiting := map[string]int{}
	for key := range rebuilds {
		for _, up := range g.Upstreams(key) {
			if _, ok := rebuilds[up]; ok {
				waiting[key]++
			}
		}
	}
	var ready []string
	for key := range rebuilds {
		if waiting[key] == 0 {
			ready = append(ready, key)
		}
	}
	ordered := make([]string, 0, len(rebuilds))
	for len(ready) > 0 {
		slices.Sort(ready)
		key := ready[0]
		ready = ready[1:]
		ordered = append(ordered, key)
		for _, down := range g.Downstreams(key) {
			if _, ok := rebuilds[down]; !ok {
				continue
			}
			if waiting[down]--; waiting[down] == 0 {
				ready = append(ready, down)
			}
		}
	}
	if len(ordered) < len(rebuilds) {
		// A cycle in the graph leaves its members waiting; keep them, by key.
		var rest []string
		for key := range rebuilds {
			if !slices.Contains(ordered, key) {
				rest = append(rest, key)
			}
		}
		slices.Sort(rest)
		ordered = append(ordered, rest...)
	}
	return ordered
}

// DependentsCheckMode says whether a dependents check stops the load or only reports.
type DependentsCheckMode string

const (
	// CheckMode stops the load when a dependant is neither rebuilt nor named by an operator.
	CheckMode DependentsCheckMode = "check"
	// ReportMode lists the dependants and never stops the load.
	ReportMode DependentsCheckMode = "report"
)

// DependentsCheck is the spec of the check a seed's pod runs before its load.
type DependentsCheck struct {
	Mode   DependentsCheckMode
	Family warehouse.Family
	// Relation is the seed's warehouse relation.
	Relation string
	// Allowed are the relations of the views the run rebuilds.
	Allowed []string
	// Acknowledged are the objects an operator named.
	Acknowledged []string
}

// DependentsCheck returns the check for the load, in check mode on every
// engine, or nil when the load keeps the table or is refused.
func (p Plan) DependentsCheck(acknowledged []string) *DependentsCheck {
	return p.dependentsCheck(CheckMode, acknowledged)
}

// ReportDependentsCheck returns the report-mode dependents check with nothing
// acknowledged, the one a release's seed-build leg runs, or nil when the load
// keeps the table or is refused.
func (p Plan) ReportDependentsCheck() *DependentsCheck {
	return p.dependentsCheck(ReportMode, nil)
}

func (p Plan) dependentsCheck(mode DependentsCheckMode, acknowledged []string) *DependentsCheck {
	if !p.Load.DropsTable || p.Load.Refusal != "" {
		return nil
	}
	allowed := make([]string, 0, len(p.Rebuilds))
	for _, r := range p.Rebuilds {
		allowed = append(allowed, r.Relation)
	}
	return &DependentsCheck{
		Mode:         mode,
		Family:       p.Family,
		Relation:     p.Seed.Relation,
		Allowed:      NormalizeObjects(allowed),
		Acknowledged: NormalizeObjects(acknowledged),
	}
}
