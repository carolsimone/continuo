package uow_test

import (
	"testing"

	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// plantedModels is the fake the contract suite drives, with a way to plant a
// live release through it.
type plantedModels struct{ *uow.FakeLiveScheduleModels }

func (p plantedModels) PlantLiveRelease(_ *testing.T, tenantID string, scheduleNames ...string) {
	if p.Counts == nil {
		p.Counts = map[string]map[string]int{}
	}
	counts := map[string]int{}
	for _, name := range scheduleNames {
		counts[name]++
	}
	p.Counts[tenantID] = counts
}

// The fake holds the behaviour every LiveScheduleModels shares, as the Postgres
// adapter does (TestLiveScheduleModelRepository_HoldsTheLiveScheduleModelsContract),
// so a test that runs on the fake sees what production would count.
func TestFakeLiveScheduleModels_HoldsTheLiveScheduleModelsContract(t *testing.T) {
	repositorytest.RunLiveScheduleModelsContract(t, func(*testing.T) repositorytest.LiveScheduleModelStore {
		return plantedModels{&uow.FakeLiveScheduleModels{}}
	})
}
