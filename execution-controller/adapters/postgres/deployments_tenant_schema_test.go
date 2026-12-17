//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A deployment names the tenant of the dispatch it runs. The column is NOT NULL
// and has no default, so an insert that leaves the tenant out fails.
func TestExecutionSchema_DeploymentsHaveATenant(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()

	var column struct {
		DataType   string  `db:"data_type"`
		IsNullable string  `db:"is_nullable"`
		Default    *string `db:"column_default"`
	}
	require.NoError(t, db.Get(&column,
		`SELECT data_type, is_nullable, column_default FROM information_schema.columns
		  WHERE table_schema = 'public' AND table_name = 'deployments' AND column_name = 'tenant_id'`))
	assert.Equal(t, "text", column.DataType)
	assert.Equal(t, "NO", column.IsNullable)
	assert.Nil(t, column.Default, "an insert must name its tenant")
}

// A deployment is stored with the tenant of its command and read back with it:
// a production attempt's from its dispatch, a release check leg's from its leg
// request, whichever mode it is.
func TestRepo_ADeploymentKeepsItsTenant(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	cmd := validCmd()
	cmd.TenantID = "acme"
	added, err := repo.AddAttempt(ctx, model.NewDeployment(cmd, nil, time.Now()))
	require.NoError(t, err)
	require.True(t, added)

	got, found, err := repo.LoadByTaskAttempt(ctx, cmd.TaskID, cmd.Attempt)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "acme", got.TenantID())
	assert.Equal(t, "acme", got.Command().TenantID)

	releaseID := "rel-" + uuid.NewString()
	legs := map[model.Mode]*model.Deployment{}
	for _, mode := range []model.Mode{model.ModeValidation, model.ModeSeedBuild, model.ModeCompile} {
		vcmd := validValidationCmd(releaseID, "node-"+string(mode))
		vcmd.TenantID = "globex"
		switch mode {
		case model.ModeValidation:
			legs[mode] = model.NewValidationDeployment(vcmd, nil, time.Now(), false)
		case model.ModeSeedBuild:
			legs[mode] = model.NewSeedBuildDeployment(vcmd, nil, time.Now())
		case model.ModeCompile:
			legs[mode] = model.NewCompileDeployment(vcmd, nil, time.Now())
		}
		require.NoError(t, repo.Add(ctx, legs[mode]))
	}
	for mode, leg := range legs {
		var column string
		require.NoError(t, db.Get(&column, `SELECT tenant_id FROM deployments WHERE id = $1`, leg.ID()))
		assert.Equal(t, "globex", column, "%s leg's row", mode)

		read, err := repo.GetByReleaseNode(ctx, leg.ReleaseCheck(), leg.ValidationCommand().NodeID, mode)
		require.NoError(t, err)
		assert.Equal(t, "globex", read.TenantID(), "%s leg read back", mode)
		assert.Equal(t, "globex", read.ValidationCommand().TenantID, "%s leg's command read back", mode)
	}
}
