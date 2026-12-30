package model_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

const gibibyte = int64(1) << 30

func TestMaxJobSizes_LooksUpEachFieldInTheProjectThenInTheDefault(t *testing.T) {
	most := model.MaxJobSizes{
		Default: model.JobAmounts{MemoryBytes: 8 * gibibyte, CPUMillicores: 4000},
		Projects: map[string]model.JobAmounts{
			"ml":    {MemoryBytes: 64 * gibibyte},
			"sales": {CPUMillicores: 500},
		},
	}
	assert.Equal(t, model.JobAmounts{MemoryBytes: 64 * gibibyte, CPUMillicores: 4000}, most.Of("ml"))
	assert.Equal(t, model.JobAmounts{MemoryBytes: 8 * gibibyte, CPUMillicores: 500}, most.Of("sales"))
	assert.Equal(t, model.JobAmounts{MemoryBytes: 8 * gibibyte, CPUMillicores: 4000}, most.Of("finance"))
	assert.Equal(t, model.JobAmounts{MemoryBytes: 8 * gibibyte, CPUMillicores: 4000}, most.Of(""))
}

func TestMaxJobSizes_SaysWhatAnAskedSizeIsOver(t *testing.T) {
	most := model.MaxJobSizes{
		Default:  model.JobAmounts{MemoryBytes: 8 * gibibyte, CPUMillicores: 4000},
		Projects: map[string]model.JobAmounts{"tiny": {MemoryBytes: 512 << 20, CPUMillicores: 250}},
	}
	for name, tc := range map[string]struct {
		project string
		asked   model.JobAmounts
		want    string
	}{
		"asks for nothing":       {"ml", model.JobAmounts{}, ""},
		"at the maximum":         {"ml", model.JobAmounts{MemoryBytes: 8 * gibibyte, CPUMillicores: 4000}, ""},
		"over the memory":        {"ml", model.JobAmounts{MemoryBytes: 32 * gibibyte}, "asks for 32Gi of memory, the maximum for project ml is 8Gi"},
		"one byte over":          {"ml", model.JobAmounts{MemoryBytes: 8*gibibyte + 1}, "asks for 8589934593 of memory, the maximum for project ml is 8Gi"},
		"over the CPU":           {"ml", model.JobAmounts{CPUMillicores: 4500}, "asks for 4500m of CPU, the maximum for project ml is 4"},
		"over a project's own":   {"tiny", model.JobAmounts{MemoryBytes: gibibyte, CPUMillicores: 200}, "asks for 1Gi of memory, the maximum for project tiny is 512Mi"},
		"over both":              {"tiny", model.JobAmounts{MemoryBytes: gibibyte, CPUMillicores: 1000}, "asks for 1Gi of memory and 1 of CPU, the maximum for project tiny is 512Mi and 250m"},
		"of a Job of no project": {"", model.JobAmounts{MemoryBytes: 32 * gibibyte}, "asks for 32Gi of memory, the maximum is 8Gi"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, most.Exceeded(tc.project, tc.asked))
		})
	}
}

func TestMaxJobSizes_WithNoMaximumOfAFieldBoundsNothing(t *testing.T) {
	asked := model.JobAmounts{MemoryBytes: 1024 * gibibyte, CPUMillicores: 64_000}
	assert.Empty(t, model.MaxJobSizes{}.Exceeded("ml", asked))
	assert.Equal(t, "asks for 64 of CPU, the maximum for project ml is 4",
		model.MaxJobSizes{Default: model.JobAmounts{CPUMillicores: 4000}}.Exceeded("ml", asked))
}

func TestMemoryTextAndCPUText_WriteAValueAsKubernetesDoes(t *testing.T) {
	for want, bytes := range map[string]int64{"0": 0, "1000": 1000, "400Mi": 400 << 20, "2Gi": 2 * gibibyte, "1Ti": 1024 * gibibyte} {
		assert.Equal(t, want, model.MemoryText(bytes))
	}
	for want, milli := range map[string]int64{"0": 0, "250m": 250, "1": 1000, "1500m": 1500, "64": 64_000} {
		assert.Equal(t, want, model.CPUText(milli))
	}
}

func TestTwoMaximumsAreEqualWhenEveryProjectHasTheSame(t *testing.T) {
	most := func(ml int64) model.MaxJobSizes {
		return model.MaxJobSizes{Default: model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000},
			Projects: map[string]model.JobAmounts{"ml": {MemoryBytes: ml}}}
	}
	assert.True(t, most(64<<30).Equal(most(64<<30)))
	assert.False(t, most(64<<30).Equal(most(32<<30)), "a project's own")
	assert.False(t, most(64<<30).Equal(model.MaxJobSizes{Default: most(0).Default}), "a project left out")
	assert.False(t, most(64<<30).Equal(model.MaxJobSizes{Projects: most(64 << 30).Projects}), "the default")
	assert.True(t, model.MaxJobSizes{}.Equal(model.MaxJobSizes{Projects: map[string]model.JobAmounts{}}), "no project of its own")
}
