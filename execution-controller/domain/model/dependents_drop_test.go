package model_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

// seedLoad is a production attempt of a seed's full refresh whose check-mode
// dependents check runs on family and names acknowledged.
func seedLoad(family warehouse.Family, mode seedreload.DependentsCheckMode, acknowledged ...string) *model.Deployment {
	return model.NewDeployment(command.DeployTask{
		TaskID: uuid.New().String(), RunID: uuid.New().String(), JobName: "finance-analytics-seed-fx-0",
		NodeType: "dbt-seed", SchemaName: "analytics", TableName: "seed_fx",
		DependentsCheck: &seedreload.DependentsCheck{Mode: mode, Family: family, Relation: "analytics.seed_fx",
			Allowed: []string{"analytics.fx_current"}, Acknowledged: acknowledged},
	}, nil, time.Now())
}

// loaded are the facts of a load that ended with exitCode after a dependents
// check that found findings.
func loaded(exitCode int32, findings *seedreload.Findings) model.AttemptFacts {
	return model.AttemptFacts{ExitCode: &exitCode, DependentsCheck: findings}
}

// On a late_binding engine the objects an operator acknowledged survive the
// load, so once a check-mode load has succeeded execution-controller drops
// them itself, as Postgres's cascade does inside the load.
func TestAcknowledgedToDrop_ASuccessfulLateBindingLoadDropsWhatTheOperatorAcknowledged(t *testing.T) {
	d := seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report", "bi.fx_daily")
	assert.Equal(t, []string{"bi.fx_daily", "bi.fx_report"}, d.AcknowledgedToDrop(loaded(0, &seedreload.Findings{Checked: true})))
}

func TestAcknowledgedToDrop_NamesNothingWhereNoDropIsDue(t *testing.T) {
	findings := &seedreload.Findings{Checked: true}
	for name, c := range map[string]struct {
		d     *model.Deployment
		facts model.AttemptFacts
	}{
		"a schema_bound engine, whose cascade dropped them": {seedLoad(warehouse.SchemaBound, seedreload.CheckMode, "bi.fx_report"), loaded(0, findings)},
		"a report-mode check":                               {seedLoad(warehouse.LateBinding, seedreload.ReportMode, "bi.fx_report"), loaded(0, findings)},
		"nothing acknowledged":                              {seedLoad(warehouse.LateBinding, seedreload.CheckMode), loaded(0, findings)},
		"a load that failed":                                {seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report"), loaded(1, findings)},
		"no findings":                                       {seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report"), loaded(0, nil)},
		"drops already recorded": {seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report"),
			loaded(0, &seedreload.Findings{Checked: true, Drops: []seedreload.Drop{{Schema: "bi", Name: "fx_report", Outcome: seedreload.DropDropped}}})},
		"no dependents check": {model.NewDeployment(deployableCmd(), nil, time.Now()), loaded(0, findings)},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Empty(t, c.d.AcknowledgedToDrop(c.facts))
		})
	}
}

func TestDeployment_RecordDropsSetsThemOnFindingsThatHoldNone(t *testing.T) {
	drops := []seedreload.Drop{{Schema: "bi", Name: "fx_report", Kind: "view", Outcome: seedreload.DropDropped}}
	findings := &seedreload.Findings{Checked: true}
	d := seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report")
	d.Observe(model.AttemptFacts{DependentsCheck: findings})

	assert.True(t, d.RecordDrops(drops))

	assert.Equal(t, drops, d.Facts().DependentsCheck.Drops)
	assert.Empty(t, findings.Drops, "the findings the caller holds are not changed")
	assert.False(t, d.RecordDrops([]seedreload.Drop{{Schema: "bi", Name: "other"}}), "drops already set stay")
	assert.Equal(t, drops, d.Facts().DependentsCheck.Drops)
}

func TestDeployment_RecordDropsNeedsFindingsAndDrops(t *testing.T) {
	d := seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report")
	assert.False(t, d.RecordDrops([]seedreload.Drop{{Schema: "bi", Name: "fx_report"}}), "no findings")
	d.Observe(model.AttemptFacts{DependentsCheck: &seedreload.Findings{}})
	assert.False(t, d.RecordDrops(nil), "no drops")
	assert.Nil(t, d.Facts().DependentsCheck.Drops)
}
