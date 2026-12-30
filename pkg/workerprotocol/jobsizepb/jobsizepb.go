// Package jobsizepb maps the maximum Job size (model.MaxJobSizes) to and from
// its message on the worker connection (worker.v1.MaxJobSizes): the worker
// tells it with ToProto and execution-controller reads it with FromProto.
package jobsizepb

import (
	"github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
)

// ToProto is m as the worker tells it.
func ToProto(m model.MaxJobSizes) *workerv1.MaxJobSizes {
	out := &workerv1.MaxJobSizes{Default: amounts(m.Default)}
	if len(m.Projects) > 0 {
		out.Projects = make(map[string]*workerv1.JobAmounts, len(m.Projects))
		for name, most := range m.Projects {
			out.Projects[name] = amounts(most)
		}
	}
	return out
}

func amounts(a model.JobAmounts) *workerv1.JobAmounts {
	return &workerv1.JobAmounts{MemoryBytes: a.MemoryBytes, CpuMillicores: a.CPUMillicores}
}

// FromProto is the maximum Job size the worker told. A size below 0 is not set.
func FromProto(m *workerv1.MaxJobSizes) model.MaxJobSizes {
	out := model.MaxJobSizes{Default: fromAmounts(m.GetDefault())}
	if projects := m.GetProjects(); len(projects) > 0 {
		out.Projects = make(map[string]model.JobAmounts, len(projects))
		for name, most := range projects {
			out.Projects[name] = fromAmounts(most)
		}
	}
	return out
}

func fromAmounts(a *workerv1.JobAmounts) model.JobAmounts {
	return model.JobAmounts{MemoryBytes: max(a.GetMemoryBytes(), 0), CPUMillicores: max(a.GetCpuMillicores(), 0)}
}
