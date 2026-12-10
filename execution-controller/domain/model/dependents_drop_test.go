package model_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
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

// loaded is d once its load ended with exitCode after a dependents check
// that found findings.
func loaded(d *model.Deployment, exitCode int32, findings *seedreload.Findings) *model.Deployment {
	d.Observe(model.AttemptFacts{ExitCode: &exitCode, DependentsCheck: findings})
	return d
}

// On a late_binding engine the objects an operator acknowledged survive the
// load, so once a check-mode load has succeeded execution-controller drops
// them itself, as Postgres's cascade does inside the load.
func TestDependentsDropDue_ASuccessfulLateBindingLoadDropsWhatTheOperatorAcknowledged(t *testing.T) {
	d := loaded(seedLoad(warehouse.LateBinding, seedreload.CheckMode, " BI.Fx_Report", "bi.fx_daily"), 0, &seedreload.Findings{Checked: true})
	drop, ok := d.DependentsDropDue()
	assert.True(t, ok)
	assert.Equal(t, model.DependentsDrop{Schema: "analytics", Table: "seed_fx", Objects: []string{"bi.fx_daily", "bi.fx_report"}}, drop)
}

func TestDependentsDropDue_NoneIsDueWhereNothingIsLeftToDrop(t *testing.T) {
	findings := &seedreload.Findings{Checked: true}
	for name, d := range map[string]*model.Deployment{
		"a schema_bound engine, whose cascade dropped them": loaded(seedLoad(warehouse.SchemaBound, seedreload.CheckMode, "bi.fx_report"), 0, findings),
		"a report-mode check":                               loaded(seedLoad(warehouse.LateBinding, seedreload.ReportMode, "bi.fx_report"), 0, findings),
		"nothing acknowledged":                              loaded(seedLoad(warehouse.LateBinding, seedreload.CheckMode), 0, findings),
		"a load that failed":                                loaded(seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report"), 1, findings),
		"no findings":                                       loaded(seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report"), 0, nil),
		"drops already recorded": loaded(seedLoad(warehouse.LateBinding, seedreload.CheckMode, "bi.fx_report"), 0,
			&seedreload.Findings{Checked: true, Drops: []seedreload.Drop{{Schema: "bi", Name: "fx_report", Outcome: pkgmodel.DependentsDropOutcomeDropped}}}),
		"no dependents check": loaded(model.NewDeployment(deployableCmd(), nil, time.Now()), 0, findings),
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := d.DependentsDropDue()
			assert.False(t, ok)
		})
	}
}

func TestDependentsDrop_FailedWithMarksEveryObjectFailed(t *testing.T) {
	drop := model.DependentsDrop{Schema: "analytics", Table: "seed_fx", Objects: []string{"bi.fx_daily", "bi.fx_report"}}
	assert.Equal(t, []seedreload.Drop{
		{Schema: "bi", Name: "fx_daily", Outcome: pkgmodel.DependentsDropOutcomeFailed, Error: "the drop Job did not end"},
		{Schema: "bi", Name: "fx_report", Outcome: pkgmodel.DependentsDropOutcomeFailed, Error: "the drop Job did not end"},
	}, drop.FailedWith("the drop Job did not end"))
}

func TestDeployment_RecordDropsSetsThemOnFindingsThatHoldNone(t *testing.T) {
	drops := []seedreload.Drop{{Schema: "bi", Name: "fx_report", Kind: "view", Outcome: pkgmodel.DependentsDropOutcomeDropped}}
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
