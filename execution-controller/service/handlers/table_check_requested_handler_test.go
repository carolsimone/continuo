package handlers_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table check request becomes one table_check row per project, named by
// the project, whose Job asks with that project's own login which of its
// tables production holds. No row waits for a candidate schema: the table
// check builds nothing.
func TestTableCheckRequestedHandler_EnqueuesOneRowPerProject(t *testing.T) {
	depl := &stubDeploymentsRepo{}
	u := &fakes.FakeUnitOfWork{Deployments: depl}
	evt := events.TableCheckRequested{
		TenantID:  "default",
		ReleaseID: "rel-tc-1",
		Project:   "core",
		Projects: []events.TableCheckProject{
			{Project: "finance", Tables: []string{"finance.table_a", "finance.table_b"}},
			{Project: "other", Tables: []string{"other.table_xx"}},
		},
	}
	msgProcID := uuid.New()

	require.NoError(t, handlers.NewTableCheckRequestedHandler(discardLogger()).Handle(context.Background(), u, evt, msgProcID))

	require.Len(t, depl.added, 2)
	finance := depl.added[0]
	assert.Equal(t, model.ModeTableCheck, finance.Mode())
	assert.Equal(t, model.StatusPending, finance.Status(), "nothing to wait for")
	assert.True(t, finance.IsDeployable())
	require.NotNil(t, finance.MessageProcessingID())
	assert.Equal(t, msgProcID, *finance.MessageProcessingID())
	cmd := finance.ValidationCommand()
	assert.Equal(t, "rel-tc-1", cmd.ReleaseID)
	assert.Equal(t, "finance", cmd.NodeID, "a project's row is named by the project")
	assert.Equal(t, "finance", cmd.ProjectName, "its Job runs with the project's own login")
	assert.Equal(t, "core", cmd.ReleaseProject)
	assert.Equal(t, []string{"finance.table_a", "finance.table_b"}, cmd.Tables)
	assert.Equal(t, handlers.BuildValidationJobName("rel-tc-1", "table-check-finance"), cmd.JobName)
	assert.Empty(t, cmd.CandidateSchema)
	assert.Equal(t, "default", cmd.TenantID)

	assert.Equal(t, "other", depl.added[1].NodeID())
	assert.Equal(t, []string{"other.table_xx"}, depl.added[1].ValidationCommand().Tables)
}
