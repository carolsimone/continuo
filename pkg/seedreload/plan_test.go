package seedreload_test

import (
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

const seedKey = "analytics.seed_fx_rates_eur"

// estate is a map-backed Graph built from nodes and their upstream keys.
type estate struct {
	nodes map[string]seedreload.Node
	up    map[string][]string
}

func (e estate) Node(key string) (seedreload.Node, bool) {
	n, ok := e.nodes[key]
	return n, ok
}

func (e estate) Upstreams(key string) []string {
	out := slices.Clone(e.up[key])
	sort.Strings(out)
	return out
}

func (e estate) Downstreams(key string) []string {
	var out []string
	for k, ups := range e.up {
		if slices.Contains(ups, key) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func fxEstate() estate {
	e := estate{nodes: map[string]seedreload.Node{}, up: map[string][]string{}}
	add := func(key, nodeType, materialized, schedule string, upstreams ...string) {
		e.nodes[key] = seedreload.Node{Key: key, NodeType: nodeType, Materialized: materialized, Schedule: schedule, Relation: key}
		e.up[key] = upstreams
	}
	add(seedKey, "dbt-seed", "seed", "seed")
	add("analytics.fx_rates_current", "dbt-model", "view", "hourly", seedKey)
	add("analytics.fx_rates_latest_eur", "dbt-model", "view", "hourly", "analytics.fx_rates_current")
	add("analytics.fx_rates_mv", "dbt-model", "materialized_view", "", "analytics.fx_rates_current")
	add("analytics.fx_rates_clean", "dbt-model", "ephemeral", "", seedKey)
	add("analytics.fx_rates_clean_view", "dbt-model", "view", "", seedKey, "analytics.fx_rates_clean")
	add("analytics.fx_transactions_eur", "dbt-model", "table", "daily", seedKey)
	add("analytics.fx_daily", "dbt-model", "incremental", "", "analytics.fx_rates_current")
	add("analytics.fx_snap", "dbt-snapshot", "snapshot", "", "analytics.fx_rates_current")
	add("analytics.py_fx", "python-node", "", "", "analytics.fx_rates_current")
	n := e.nodes["analytics.fx_rates_current"]
	n.Relation = "analytics.fx_rates_now"
	e.nodes["analytics.fx_rates_current"] = n
	return e
}

func keysOf(rs []seedreload.Rebuild) []string {
	out := make([]string, 0, len(rs))
	for _, r := range rs {
		out = append(out, r.Key)
	}
	return out
}

func rebuildsByKey(p seedreload.Plan) map[string]seedreload.Rebuild {
	out := map[string]seedreload.Rebuild{}
	for _, r := range p.Rebuilds {
		out[r.Key] = r
	}
	return out
}

// The load rule is the same on every family: each case plans the same
// operation, the same drop of the table, the same refusal and the same
// override on schema_bound and late_binding. Only the reason of an override
// says how the engine creates the table again: on Postgres dbt drops it, on
// Trino the seed load macro replaces it in one commit (the per-engine test
// below holds DuckDB's).
func TestPlanSeed_TheLoadIsTheSameOnEveryFamily(t *testing.T) {
	yes, no := true, false
	full, run := model.OperationFullRefresh, model.OperationRun
	disabled := model.FailureReasonSeedFullRefreshDisabled
	overridden := map[warehouse.Family]string{
		warehouse.SchemaBound: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again",
		warehouse.LateBinding: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is created again",
	}
	for _, c := range []struct {
		name    string
		setting *bool
		change  seedreload.Change
		trigger seedreload.Trigger
		want    seedreload.Load
	}{
		{"unset rows", nil, seedreload.ChangeRows, seedreload.TriggerLoad, seedreload.Load{Operation: run}},
		{"unset columns", nil, seedreload.ChangeColumns, seedreload.TriggerLoad, seedreload.Load{Operation: full, DropsTable: true, Reason: "columns changed"}},
		{"true rows", &yes, seedreload.ChangeRows, seedreload.TriggerLoad, seedreload.Load{Operation: run, DropsTable: true, Reason: "+full_refresh: true re-creates the table on every load"}},
		{"true columns", &yes, seedreload.ChangeColumns, seedreload.TriggerLoad, seedreload.Load{Operation: run, DropsTable: true, Reason: "columns changed; +full_refresh: true re-creates the table on every load"}},
		{"false rows", &no, seedreload.ChangeRows, seedreload.TriggerLoad, seedreload.Load{Operation: run}},
		{"false columns", &no, seedreload.ChangeColumns, seedreload.TriggerLoad, seedreload.Load{Operation: full, Refusal: disabled, Reason: "columns changed; +full_refresh: false keeps the table, so no command can apply the change"}},
		{"unset operator", nil, seedreload.ChangeRows, seedreload.TriggerFullRefresh, seedreload.Load{Operation: full, DropsTable: true, Reason: "full refresh requested by an operator"}},
		{"true operator", &yes, seedreload.ChangeRows, seedreload.TriggerFullRefresh, seedreload.Load{Operation: run, DropsTable: true, Reason: "full refresh requested by an operator; +full_refresh: true re-creates the table on every load"}},
		{"false operator", &no, seedreload.ChangeRows, seedreload.TriggerFullRefresh, seedreload.Load{Operation: run, DropsTable: true, OverridesFullRefreshSetting: true}},
		{"false operator columns", &no, seedreload.ChangeColumns, seedreload.TriggerFullRefresh, seedreload.Load{Operation: run, DropsTable: true, OverridesFullRefreshSetting: true}},
		{"unset operator columns", nil, seedreload.ChangeColumns, seedreload.TriggerFullRefresh, seedreload.Load{Operation: full, DropsTable: true, Reason: "full refresh requested by an operator"}},
		{"true operator columns", &yes, seedreload.ChangeColumns, seedreload.TriggerFullRefresh, seedreload.Load{Operation: run, DropsTable: true, Reason: "full refresh requested by an operator; +full_refresh: true re-creates the table on every load"}},
	} {
		for _, family := range []warehouse.Family{warehouse.SchemaBound, warehouse.LateBinding} {
			t.Run(c.name+" "+string(family), func(t *testing.T) {
				seed := fxEstate()
				s := seed.nodes[seedKey]
				s.FullRefresh = c.setting
				seed.nodes[seedKey] = s
				engine := map[warehouse.Family]string{warehouse.SchemaBound: "postgres", warehouse.LateBinding: "trino"}[family]
				want := c.want
				if want.OverridesFullRefreshSetting {
					want.Reason = overridden[family]
				}
				got := seedreload.PlanSeed(seedreload.Request{Seed: s, Family: family, Engine: engine, Change: c.change, Trigger: c.trigger}, seed)
				assert.Equal(t, want, got.Load)
				// The views rebuilt and the nodes left to their schedule do not
				// depend on the family either.
				schemaBound := seedreload.PlanSeed(seedreload.Request{Seed: s, Family: warehouse.SchemaBound, Engine: "postgres", Change: c.change, Trigger: c.trigger}, seed)
				assert.Equal(t, keysOf(schemaBound.Rebuilds), keysOf(got.Rebuilds))
				assert.Equal(t, schemaBound.RefreshOnSchedule, got.RefreshOnSchedule)
				if want.DropsTable {
					assert.Equal(t, []string{"analytics.fx_rates_clean_view", "analytics.fx_rates_current", "analytics.fx_rates_latest_eur", "analytics.fx_rates_mv"}, keysOf(got.Rebuilds))
				} else {
					assert.Empty(t, got.Rebuilds)
				}
			})
		}
	}
}

// A load that keeps the table plans nothing below the seed on Trino too: no
// rebuild, no node that waits for its schedule and no dependents check.
func TestPlanSeed_ANormalLoadOnALateBindingEnginePlansNothingBelowTheSeed(t *testing.T) {
	g := fxEstate()
	p := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.LateBinding, Engine: "trino", Change: seedreload.ChangeRows, Trigger: seedreload.TriggerLoad}, g)
	assert.Equal(t, seedreload.Load{Operation: model.OperationRun}, p.Load)
	assert.Empty(t, p.Rebuilds)
	assert.Empty(t, p.RefreshOnSchedule)
	assert.Nil(t, p.DependentsCheck([]string{"bi.fx_rates_report"}))
}

// A full refresh rebuilds the same views, in the same order, on every family.
// Only the reasons and a materialized view's operation differ.
func TestPlanSeed_AFullRefreshRebuildsTheSameViewsOnEveryFamily(t *testing.T) {
	g := fxEstate()
	plan := func(family warehouse.Family, engine string) seedreload.Plan {
		return seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: family, Engine: engine, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	}
	pg, tr := plan(warehouse.SchemaBound, "postgres"), plan(warehouse.LateBinding, "trino")
	want := []string{"analytics.fx_rates_clean_view", "analytics.fx_rates_current", "analytics.fx_rates_latest_eur", "analytics.fx_rates_mv"}
	assert.Equal(t, want, keysOf(pg.Rebuilds))
	assert.Equal(t, want, keysOf(tr.Rebuilds))
	assert.Equal(t, pg.RefreshOnSchedule, tr.RefreshOnSchedule)
	assert.Equal(t, model.OperationRun, rebuildsByKey(pg)["analytics.fx_rates_mv"].Operation)
	assert.Equal(t, model.OperationFullRefresh, rebuildsByKey(tr)["analytics.fx_rates_mv"].Operation)
}

func TestPlanSeed_RebuildsTheViewsBelowTheSeedInOrder(t *testing.T) {
	g := fxEstate()
	yes := true
	seed := g.nodes[seedKey]
	seed.FullRefresh = &yes
	p := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Engine: "postgres", Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.Equal(t, []string{"analytics.fx_rates_clean_view", "analytics.fx_rates_current", "analytics.fx_rates_latest_eur", "analytics.fx_rates_mv"}, keysOf(p.Rebuilds))
	byKey := rebuildsByKey(p)
	assert.Equal(t, seedreload.Rebuild{Key: "analytics.fx_rates_current", Materialized: "view", Schedule: "hourly", Relation: "analytics.fx_rates_now",
		Operation: model.OperationRun, Reason: "rebuild: dropped by the load of analytics.seed_fx_rates_eur"}, byKey["analytics.fx_rates_current"])
	assert.Equal(t, "rebuild: dropped by the load of analytics.seed_fx_rates_eur, through analytics.fx_rates_current", byKey["analytics.fx_rates_latest_eur"].Reason)
	assert.Equal(t, model.OperationRun, byKey["analytics.fx_rates_mv"].Operation)
	assert.Equal(t, []seedreload.Boundary{
		{Key: "analytics.fx_daily", Materialized: "incremental"},
		{Key: "analytics.fx_snap", Materialized: "snapshot"},
		{Key: "analytics.fx_transactions_eur", Materialized: "table", Schedule: "daily"},
		{Key: "analytics.py_fx", Materialized: "python-node"},
	}, p.RefreshOnSchedule)
}

func TestPlanSeed_AnEphemeralNodeIsWalkedThroughWithoutARebuild(t *testing.T) {
	g := fxEstate()
	g.nodes["analytics.fx_via_clean"] = seedreload.Node{Key: "analytics.fx_via_clean", NodeType: "dbt-model", Materialized: "view", Relation: "analytics.fx_via_clean"}
	g.up["analytics.fx_via_clean"] = []string{"analytics.fx_rates_clean"}
	g.nodes["analytics.fx_clean_table"] = seedreload.Node{Key: "analytics.fx_clean_table", NodeType: "dbt-model", Materialized: "table", Relation: "analytics.fx_clean_table"}
	g.up["analytics.fx_clean_table"] = []string{"analytics.fx_rates_clean"}
	yes := true
	seed := g.nodes[seedKey]
	seed.FullRefresh = &yes
	p := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Engine: "postgres", Change: seedreload.ChangeRows, Trigger: seedreload.TriggerLoad}, g)
	byKey := rebuildsByKey(p)
	require.Contains(t, byKey, "analytics.fx_via_clean")
	assert.Equal(t, "rebuild: dropped by the load of analytics.seed_fx_rates_eur", byKey["analytics.fx_via_clean"].Reason)
	assert.NotContains(t, byKey, "analytics.fx_rates_clean")
	assert.Contains(t, p.RefreshOnSchedule, seedreload.Boundary{Key: "analytics.fx_clean_table", Materialized: "table"})
}

// A dbt test below the seed or below a view it rebuilds builds no relation:
// the walk stops at it without naming it as a node that refreshes on its own
// schedule.
func TestPlanSeed_ADbtTestIsNoNodeThatRefreshesOnItsSchedule(t *testing.T) {
	g := fxEstate()
	g.nodes["analytics.not_null_seed_id"] = seedreload.Node{Key: "analytics.not_null_seed_id", NodeType: "dbt-test", Materialized: "test", Schedule: "seed"}
	g.up["analytics.not_null_seed_id"] = []string{seedKey}
	g.nodes["analytics.unique_current_id"] = seedreload.Node{Key: "analytics.unique_current_id", NodeType: "dbt-test", Materialized: "test", Schedule: "hourly"}
	g.up["analytics.unique_current_id"] = []string{"analytics.fx_rates_current"}
	yes := true
	seed := g.nodes[seedKey]
	seed.FullRefresh = &yes
	p := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Engine: "postgres", Change: seedreload.ChangeRows, Trigger: seedreload.TriggerLoad}, g)
	for _, b := range p.RefreshOnSchedule {
		assert.NotEqual(t, "dbt-test", b.Materialized, b.Key)
		assert.NotContains(t, []string{"analytics.not_null_seed_id", "analytics.unique_current_id"}, b.Key)
	}
	assert.Len(t, p.RefreshOnSchedule, 4, "the nodes the fixture stops at, and no test")
}

func TestPlanSeed_OnALateBindingEngine(t *testing.T) {
	g := fxEstate()
	p := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.LateBinding, Engine: "trino", Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	byKey := rebuildsByKey(p)
	assert.Equal(t, model.OperationFullRefresh, byKey["analytics.fx_rates_mv"].Operation)
	assert.Equal(t, model.OperationRun, byKey["analytics.fx_rates_current"].Operation)
	assert.Equal(t, "rebuild: may be stale on Trino after the load of analytics.seed_fx_rates_eur", byKey["analytics.fx_rates_current"].Reason)
	assert.Equal(t, "rebuild: may be stale on Trino after the load of analytics.seed_fx_rates_eur, through analytics.fx_rates_current", byKey["analytics.fx_rates_mv"].Reason)
}

// DuckDB's views bind late, as Trino's do: a full refresh leaves the views
// below the seed stale rather than missing, and the dependents check runs in
// check mode. dbt-duckdb's own load drops the table and creates it again, so no
// seed load macro runs.
func TestPlanSeed_OnDuckDB(t *testing.T) {
	g := fxEstate()
	p := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.LateBinding, Engine: "duckdb", Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.False(t, p.SeedLoadMacro)
	assert.Equal(t, seedreload.Load{Operation: model.OperationFullRefresh, DropsTable: true, Reason: "columns changed"}, p.Load)
	byKey := rebuildsByKey(p)
	assert.Equal(t, "rebuild: may be stale on DuckDB after the load of analytics.seed_fx_rates_eur", byKey["analytics.fx_rates_current"].Reason)
	check := p.DependentsCheck(nil)
	require.NotNil(t, check)
	assert.Equal(t, seedreload.CheckMode, check.Mode)
	assert.Equal(t, warehouse.LateBinding, check.Family)
}

// The plan says whether the seed's load runs continuo's seed load macro, the
// value pkg/warehouse states for the engine, so a preview can say whether the
// table is replaced or dropped.
func TestPlanSeed_SaysWhetherTheSeedLoadMacroRuns(t *testing.T) {
	g := fxEstate()
	for engine, want := range map[string]bool{"postgres": false, "trino": true, "duckdb": false} {
		family, err := warehouse.FamilyOf(engine)
		require.NoError(t, err)
		p := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: family, Engine: engine, Change: seedreload.ChangeRows, Trigger: seedreload.TriggerFullRefresh}, g)
		assert.Equal(t, want, p.SeedLoadMacro, engine)
	}
}

func TestPlanSeed_ALoadThatDropsNothingOrIsRefusedRebuildsNothing(t *testing.T) {
	g := fxEstate()
	no := false
	rows := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.SchemaBound, Change: seedreload.ChangeRows, Trigger: seedreload.TriggerLoad}, g)
	assert.Empty(t, rows.Rebuilds)
	assert.Empty(t, rows.RefreshOnSchedule)
	seed := g.nodes[seedKey]
	seed.FullRefresh = &no
	refused := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.Empty(t, refused.Rebuilds)
	assert.Nil(t, refused.DependentsCheck(nil))
}

func TestPlanSeed_AColumnChangeOfABootstrapReleaseIsUnvalidated(t *testing.T) {
	g := fxEstate()
	cols := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.SchemaBound, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad, Unvalidated: true}, g)
	assert.Equal(t, "columns changed; unvalidated: its release skipped validation", cols.Load.Reason)
	rows := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.LateBinding, Engine: "trino", Change: seedreload.ChangeRows, Trigger: seedreload.TriggerLoad, Unvalidated: true}, g)
	assert.Empty(t, rows.Load.Reason, "a load of new rows keeps the table, so it has nothing to say")
}

func TestPlanSeed_TheUnvalidatedNoticeEndsTheReason(t *testing.T) {
	g := fxEstate()
	yes, no := true, false
	seed := g.nodes[seedKey]
	seed.FullRefresh = &yes
	withTrue := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad, Unvalidated: true}, g)
	assert.Equal(t, "columns changed; +full_refresh: true re-creates the table on every load; unvalidated: its release skipped validation", withTrue.Load.Reason)
	trino := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.LateBinding, Engine: "trino", Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad, Unvalidated: true}, g)
	assert.Equal(t, "columns changed; +full_refresh: true re-creates the table on every load; unvalidated: its release skipped validation", trino.Load.Reason)
	seed.FullRefresh = &no
	refused := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad, Unvalidated: true}, g)
	assert.Equal(t, "columns changed; +full_refresh: false keeps the table, so no command can apply the change", refused.Load.Reason)
}

func TestPlanSeed_RebuildsAreOrderedAfterTheViewsTheyRead(t *testing.T) {
	g := estate{nodes: map[string]seedreload.Node{}, up: map[string][]string{}}
	add := func(key, materialized string, upstreams ...string) {
		g.nodes[key] = seedreload.Node{Key: key, NodeType: "dbt-model", Materialized: materialized, Relation: key}
		g.up[key] = upstreams
	}
	add(seedKey, "seed")
	add("s.zeta", "view", seedKey)
	add("s.alpha", "view", "s.zeta")
	add("s.beta", "view", "s.alpha", "s.zeta")
	p := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.LateBinding, Engine: "trino", Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.Equal(t, []string{"s.zeta", "s.alpha", "s.beta"}, keysOf(p.Rebuilds))
	assert.Equal(t, "rebuild: may be stale on Trino after the load of analytics.seed_fx_rates_eur, through s.alpha", p.Rebuilds[2].Reason)
	assert.Equal(t, []seedreload.Boundary{}, p.RefreshOnSchedule)
}

func TestDependentsCheck(t *testing.T) {
	g := fxEstate()
	pg := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.SchemaBound, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.Equal(t, &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur",
		Allowed:      []string{"analytics.fx_rates_clean_view", "analytics.fx_rates_latest_eur", "analytics.fx_rates_mv", "analytics.fx_rates_now"},
		Acknowledged: []string{"bi.fx_rates_report"}}, pg.DependentsCheck([]string{" BI.Fx_Rates_Report ", "bi.fx_rates_report", ""}))
	assert.Equal(t, seedreload.ReportMode, pg.ReportDependentsCheck().Mode)
	assert.Empty(t, pg.ReportDependentsCheck().Acknowledged)
	tr := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.LateBinding, Engine: "trino", Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.Equal(t, seedreload.CheckMode, tr.DependentsCheck(nil).Mode, "a full refresh stops on an object outside continuo on every engine")
	assert.Equal(t, warehouse.LateBinding, tr.DependentsCheck(nil).Family)
	assert.Equal(t, seedreload.ReportMode, tr.ReportDependentsCheck().Mode)
	rows := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.SchemaBound, Change: seedreload.ChangeRows, Trigger: seedreload.TriggerLoad}, g)
	assert.Nil(t, rows.DependentsCheck(nil))
	assert.Nil(t, rows.ReportDependentsCheck())
}

func TestDependentsCheck_ListsAreNeverNil(t *testing.T) {
	g := estate{nodes: map[string]seedreload.Node{}, up: map[string][]string{}}
	g.nodes[seedKey] = seedreload.Node{Key: seedKey, NodeType: "dbt-seed", Materialized: "seed", Relation: seedKey}
	p := seedreload.PlanSeed(seedreload.Request{Seed: g.nodes[seedKey], Family: warehouse.SchemaBound, Change: seedreload.ChangeColumns, Trigger: seedreload.TriggerLoad}, g)
	assert.NotNil(t, p.Rebuilds)
	assert.NotNil(t, p.RefreshOnSchedule)
	pf := p.DependentsCheck(nil)
	require.NotNil(t, pf)
	assert.Equal(t, []string{}, pf.Allowed)
	assert.Equal(t, []string{}, pf.Acknowledged)
}

func TestPlanSeed_AnOperatorsFullRefreshOfAFalseSeedRebuildsTheViewsAndChecksTheDependents(t *testing.T) {
	g := fxEstate()
	no := false
	seed := g.nodes[seedKey]
	seed.FullRefresh = &no
	p := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: warehouse.SchemaBound, Engine: "postgres", Change: seedreload.ChangeRows, Trigger: seedreload.TriggerFullRefresh}, g)
	assert.Equal(t, []string{"analytics.fx_rates_clean_view", "analytics.fx_rates_current", "analytics.fx_rates_latest_eur", "analytics.fx_rates_mv"}, keysOf(p.Rebuilds))
	check := p.DependentsCheck([]string{"bi.fx_rates_report"})
	require.NotNil(t, check)
	assert.Equal(t, seedreload.CheckMode, check.Mode)
	assert.Equal(t, []string{"bi.fx_rates_report"}, check.Acknowledged)
}

// Each supported engine says what an operator's full refresh of a seed whose
// +full_refresh is false does there: the plain seed command runs with the
// override, so execution-controller's full refresh macro makes dbt create the
// table again, on postgres and duckdb by dropping it, on trino through the
// seed load macro, which replaces it in one commit. An engine added without a
// row here fails this test.
func TestPlanSeed_WhatEachEngineDoesWithAnOperatorsFullRefreshOfAFalseSeed(t *testing.T) {
	want := map[string]seedreload.Load{
		"postgres": {Operation: model.OperationRun, DropsTable: true, OverridesFullRefreshSetting: true,
			Reason: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again"},
		"trino": {Operation: model.OperationRun, DropsTable: true, OverridesFullRefreshSetting: true,
			Reason: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is created again"},
		"duckdb": {Operation: model.OperationRun, DropsTable: true, OverridesFullRefreshSetting: true,
			Reason: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again"},
	}
	g := fxEstate()
	no := false
	seed := g.nodes[seedKey]
	seed.FullRefresh = &no
	for _, engine := range warehouse.Engines() {
		t.Run(engine, func(t *testing.T) {
			family, err := warehouse.FamilyOf(engine)
			require.NoError(t, err)
			w, ok := want[engine]
			require.True(t, ok, "engine %s has no row: say what its operator's full refresh of a +full_refresh: false seed does", engine)
			p := seedreload.PlanSeed(seedreload.Request{Seed: seed, Family: family, Engine: engine, Change: seedreload.ChangeRows, Trigger: seedreload.TriggerFullRefresh}, g)
			assert.Equal(t, w, p.Load)
		})
	}
}

// scoresEstate is a Python node, a view on its table, a materialized view on
// that view, a view through an ephemeral node, a dbt test, and the nodes the walk stops at:
// a table and a second Python node, each with a view below it.
func scoresEstate() estate {
	e := estate{nodes: map[string]seedreload.Node{}, up: map[string][]string{}}
	add := func(key, nodeType, materialized, schedule string, upstreams ...string) {
		e.nodes[key] = seedreload.Node{Key: key, NodeType: nodeType, Materialized: materialized, Schedule: schedule, Relation: key}
		e.up[key] = upstreams
	}
	add("ml.scores", "python-node", "", "hourly")
	add("mart.scores_now", "dbt-model", "view", "daily", "ml.scores")
	add("mart.scores_top", "dbt-model", "materialized_view", "", "mart.scores_now")
	add("mart.scores_clean", "dbt-model", "ephemeral", "", "ml.scores")
	add("mart.scores_public", "dbt-model", "view", "weekly", "mart.scores_clean")
	add("test.scores_not_null", "dbt-test", "", "", "ml.scores")
	add("mart.scores_history", "dbt-model", "table", "daily", "mart.scores_now")
	add("mart.below_table", "dbt-model", "view", "", "mart.scores_history")
	add("ml.report", "python-node", "", "daily", "ml.scores")
	add("mart.below_python", "dbt-model", "view", "", "ml.report")
	return e
}

// A run of a Python node that replaces its table rebuilds the views below it by
// the walk of a seed's load: whatever their schedule, through an ephemeral node,
// and no further than the first node that keeps rows of its own.
func TestRebuildsBelow_FollowsTheViewsBelowAReplacedTable(t *testing.T) {
	cases := []struct {
		engine string
		family warehouse.Family
		mv     model.Operation
		why    string
	}{
		{"postgres", warehouse.SchemaBound, model.OperationRun, "rebuild: dropped by the run of ml.scores"},
		{"trino", warehouse.LateBinding, model.OperationFullRefresh, "rebuild: may be stale on Trino after the run of ml.scores"},
		{"duckdb", warehouse.LateBinding, model.OperationFullRefresh, "rebuild: may be stale on DuckDB after the run of ml.scores"},
	}
	for _, c := range cases {
		t.Run(c.engine, func(t *testing.T) {
			e := scoresEstate()

			got := seedreload.RebuildsBelow(e.nodes["ml.scores"], c.family, c.engine, e)

			assert.Equal(t, []seedreload.Rebuild{
				{Key: "mart.scores_now", Materialized: "view", Schedule: "daily", Relation: "mart.scores_now", Operation: model.OperationRun, Reason: c.why},
				{Key: "mart.scores_public", Materialized: "view", Schedule: "weekly", Relation: "mart.scores_public", Operation: model.OperationRun, Reason: c.why},
				{Key: "mart.scores_top", Materialized: "materialized_view", Relation: "mart.scores_top", Operation: c.mv,
					Reason: c.why + ", through mart.scores_now"},
			}, got)
		})
	}
}
