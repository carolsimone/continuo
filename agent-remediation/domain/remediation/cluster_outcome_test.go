package remediation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/flow"
)

// A cluster gives its members its outcome, except a shared-upstream cluster
// that fell back, whose outcome is the cause of its fall back.
func TestCluster_MembersOutcome(t *testing.T) {
	o := &fix.NodeOutcome{Status: fix.StatusSkipped, Reason: "r", Code: "model_refused"}
	for _, tc := range []struct {
		kind   flow.ClusterKind
		status ClusterStatus
		want   *fix.NodeOutcome
	}{
		{flow.ClusterSingle, ClusterHandedOver, o},
		{flow.ClusterCrossProject, ClusterFellBack, o},
		{flow.ClusterSharedUpstream, ClusterHandedOver, o},
		{flow.ClusterSharedUpstream, ClusterFellBack, nil},
	} {
		c := Cluster{Kind: tc.kind, Status: tc.status, Outcome: o}
		assert.Equal(t, tc.want, c.MembersOutcome(), "%s %s", tc.kind, tc.status)
	}
}
