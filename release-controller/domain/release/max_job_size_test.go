package release_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/domain/release"
)

const gib = int64(1) << 30

func asking(id, project string, memory, cpu int64) release.Node {
	return release.Node{UniqueID: id, ProjectName: project, Asked: pkg_model.JobAmounts{MemoryBytes: memory, CPUMillicores: cpu}}
}

// Every node of the project that asks for more than the project's maximum is
// named, sorted by id, and no node of another project.
func TestNodesOverMaxJobSize(t *testing.T) {
	most := pkg_model.MaxJobSizes{
		Default:  pkg_model.JobAmounts{MemoryBytes: 8 * gib, CPUMillicores: 4000},
		Projects: map[string]pkg_model.JobAmounts{"ops": {MemoryBytes: 64 * gib}},
	}
	topo := release.Topology{
		asking("ml.train", "ml", 9*gib, 0),
		asking("ml.churn_score", "ml", 32*gib, 5000),
		asking("ml.at_the_maximum", "ml", 8*gib, 4000),
		asking("ml.asks_nothing", "ml", 0, 0),
		asking("finance.big", "finance", 32*gib, 0),
		asking("ops.own_maximum", "ops", 64*gib, 0),
	}

	assert.Equal(t, []release.NodeOverMaxJobSize{
		{UniqueID: "ml.churn_score", Asks: "asks for 32Gi of memory and 5 of CPU, the maximum for project ml is 8Gi and 4"},
		{UniqueID: "ml.train", Asks: "asks for 9Gi of memory, the maximum for project ml is 8Gi"},
	}, release.NodesOverMaxJobSize(topo, "ml", most))
	assert.Empty(t, release.NodesOverMaxJobSize(topo, "ops", most), "a project's own maximum replaces the default")
	assert.Empty(t, release.NodesOverMaxJobSize(topo, "ml", pkg_model.MaxJobSizes{}), "no maximum bounds nothing")
}

func TestFormatNodesOverMaxJobSize(t *testing.T) {
	one := release.NodeOverMaxJobSize{UniqueID: "ml.churn_score", Asks: "asks for 32Gi of memory, the maximum for project ml is 8Gi"}
	two := release.NodeOverMaxJobSize{UniqueID: "ml.train", Asks: "asks for 9Gi of memory, the maximum for project ml is 8Gi"}

	assert.Equal(t, "ml.churn_score asks for 32Gi of memory, the maximum for project ml is 8Gi. An admin can raise it (worker.maxJobSize)",
		release.FormatNodesOverMaxJobSize([]release.NodeOverMaxJobSize{one}))
	assert.Equal(t, "ml.churn_score asks for 32Gi of memory, the maximum for project ml is 8Gi; "+
		"ml.train asks for 9Gi of memory, the maximum for project ml is 8Gi. An admin can raise it (worker.maxJobSize)",
		release.FormatNodesOverMaxJobSize([]release.NodeOverMaxJobSize{one, two}))
}
