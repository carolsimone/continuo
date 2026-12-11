package model_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/stretchr/testify/assert"
)

// The Job an execution-controller of an earlier version created itself for a
// task's attempt carries app=dbt-job and the attempt's task and number, and
// one it created for a release check leg's node carries app=dbt-job and the
// leg's mode; each is named as the attempt's Job. A schema Job's or a
// dependents drop's try always ran on the worker, so the worker adopts
// nothing for it.
func TestTheAdoptableJobOfAnAttemptIsTheJobAnEarlierVersionCreated(t *testing.T) {
	assert.Equal(t, workerconn.AdoptableJob{Name: "dbt-public-orders-1a2b3c4d-r2",
		Labels: map[string]string{"app": "dbt-job", "task-id": "0d2a5f6e-4c1b-4c33-9a43-2f1b4bb1c2d0", "attempt": "2"}},
		model.AdoptableJobOf(model.ModeProduction, "dbt-public-orders-1a2b3c4d-r2", "0d2a5f6e-4c1b-4c33-9a43-2f1b4bb1c2d0", 2))
	for _, mode := range []model.Mode{model.ModeValidation, model.ModeSeedBuild, model.ModeCompile} {
		assert.Equal(t, workerconn.AdoptableJob{Name: "leg-job", Labels: map[string]string{"app": "dbt-job", "mode": string(mode)}},
			model.AdoptableJobOf(mode, "leg-job", "", 0), mode)
	}
	for _, mode := range model.WorkerJobModes() {
		assert.Equal(t, workerconn.AdoptableJob{}, model.AdoptableJobOf(mode, "schema-job", "", 0), mode)
	}
}
