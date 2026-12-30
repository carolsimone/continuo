package jobsizepb_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol/jobsizepb"
)

func TestTheMaximumJobSizeCrossesTheWire(t *testing.T) {
	most := model.MaxJobSizes{
		Default:  model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000},
		Projects: map[string]model.JobAmounts{"ml": {MemoryBytes: 64 << 30}, "sales": {CPUMillicores: 500}},
	}
	raw, err := proto.Marshal(jobsizepb.ToProto(most))
	require.NoError(t, err)
	var got workerv1.MaxJobSizes
	require.NoError(t, proto.Unmarshal(raw, &got))

	assert.Equal(t, int64(8589934592), got.GetDefault().GetMemoryBytes())
	assert.Equal(t, int64(4000), got.GetDefault().GetCpuMillicores())
	assert.Equal(t, int64(68719476736), got.GetProjects()["ml"].GetMemoryBytes())
	assert.Equal(t, int64(500), got.GetProjects()["sales"].GetCpuMillicores())
	assert.Equal(t, most, jobsizepb.FromProto(&got))
}

// A size below 0 is no size a worker sends, so it reads as not set.
func TestASizeBelowZeroReadsAsNotSet(t *testing.T) {
	assert.Equal(t, model.MaxJobSizes{Default: model.JobAmounts{CPUMillicores: 4000}},
		jobsizepb.FromProto(&workerv1.MaxJobSizes{Default: &workerv1.JobAmounts{MemoryBytes: -1, CpuMillicores: 4000}}))
}
