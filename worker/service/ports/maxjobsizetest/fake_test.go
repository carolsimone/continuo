package maxjobsizetest_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/ports/maxjobsizetest"
)

// fakeSource drives the fake as the contract drives a ConfigMap.
type fakeSource struct{ *maxjobsizetest.Fake }

func (f fakeSource) Write(t testing.TB, cpu, memory, mlMemory string) {
	quantity := func(text string) resource.Quantity {
		q, err := resource.ParseQuantity(text)
		require.NoError(t, err)
		return q
	}
	cores, all, ml := quantity(cpu), quantity(memory), quantity(mlMemory)
	f.Hold(pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: cores.MilliValue(), MemoryBytes: all.Value()},
		Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: ml.Value()}}})
}

func (f fakeSource) DropKey(testing.TB) {
	f.Hold(pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8 << 30}})
}

func (f fakeSource) WriteUnreadable(testing.TB) {
	f.Unreadable(errors.New(`default.memory "lots" is no whole number`))
}

func (fakeSource) ChangeAnotherKey(testing.TB) {}

func (f fakeSource) Delete(testing.TB) { f.Missing() }

func TestTheFakeKeepsTheContract(t *testing.T) {
	maxjobsizetest.RunContract(t, func(*testing.T) maxjobsizetest.Source {
		return fakeSource{maxjobsizetest.NewFake("the key maxJobSize of ConfigMap continuo-worker-settings")}
	})
}
