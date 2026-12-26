package workergrpc

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"testing"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each kind of intent becomes the message of its own kind, numbered and at the
// lease's epoch; a Stop and a Claim carry only their attempt, and a StopRun
// its run and the attempts it names.
func TestIntentToProtoCarriesEachKindAsItsOwnMessage(t *testing.T) {
	attempt := uuid.New()
	run, err := intentToProto(domain.Intent{Number: 3, Kind: domain.IntentKindRun, Attempt: attempt, StartBy: time.Now(),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: "job-1"}}}, 7)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), run.GetIntent().GetNumber())
	assert.Equal(t, uint64(7), run.GetIntent().GetEpoch())
	assert.Equal(t, attempt.String(), run.GetIntent().GetRun().GetAttempt())
	assert.Equal(t, "job-1", run.GetIntent().GetRun().GetRecipe().GetJob().GetName())

	stop, err := intentToProto(domain.Intent{Number: 4, Kind: domain.IntentKindStop, Attempt: attempt}, 7)
	require.NoError(t, err)
	assert.Equal(t, attempt.String(), stop.GetIntent().GetStop().GetAttempt())
	assert.Nil(t, stop.GetIntent().GetRun())

	claim, err := intentToProto(domain.Intent{Number: 5, Kind: domain.IntentKindClaim, Attempt: attempt}, 7)
	require.NoError(t, err)
	assert.Equal(t, attempt.String(), claim.GetIntent().GetClaim().GetAttempt())
	assert.Nil(t, claim.GetIntent().GetRun())

	runID, other := uuid.New(), uuid.New()
	stopRun, err := intentToProto(domain.Intent{Number: 6, Kind: domain.IntentKindStopRun, Run: runID,
		Attempts: []uuid.UUID{attempt, other}}, 7)
	require.NoError(t, err)
	assert.Equal(t, runID.String(), stopRun.GetIntent().GetStopRun().GetRun())
	assert.Equal(t, []string{attempt.String(), other.String()}, stopRun.GetIntent().GetStopRun().GetAttempts())
	assert.Nil(t, stopRun.GetIntent().GetStop())
}

// A moment run-controller did not tell is unset on the message, never the year
// 1: a retry has no task ready.
func TestIntentToProtoLeavesOutAMomentNobodyTold(t *testing.T) {
	dispatched := time.Date(2026, 12, 26, 8, 0, 3, 0, time.UTC)
	run, err := intentToProto(domain.Intent{Number: 3, Kind: domain.IntentKindRun, Attempt: uuid.New(), StartBy: time.Now(),
		TaskAttempt: &domain.TaskAttempt{Number: 1, DispatchedAt: &dispatched}}, 7)
	require.NoError(t, err)
	told := run.GetIntent().GetRun().GetTaskAttempt()
	assert.Equal(t, int32(1), told.GetNumber())
	assert.Nil(t, told.GetTaskReadyAt())
	assert.Equal(t, dispatched, told.GetDispatchedAt().AsTime())
}

// A Run's recipe crosses with every part of each container, its secret roles
// included, in order, and with its Job's project.
func TestIntentToProtoCarriesTheRecipesRolesAndProject(t *testing.T) {
	r := recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: "job-1", Project: "crm"}, Containers: []recipe.Container{{
		Name: "python-job", Image: "acme/crm@sha256:aa", Command: []string{"continuo-runtime", "run"},
		Env: []recipe.EnvVar{{Name: "NODE_ID", Value: "analytics.churn"}},
		Roles: []recipe.Role{{Name: pkgmodel.SecretRoleAPISecret, Secret: "continuo-api-crm"}, {Name: pkgmodel.SecretRoleWarehouse},
			{Name: pkgmodel.SecretRoleCSVSource}},
		Profile: recipe.ProfileBaseWritableRoot,
	}}}
	run, err := intentToProto(domain.Intent{Number: 3, Kind: domain.IntentKindRun, Attempt: uuid.New(), StartBy: time.Now(), Recipe: r}, 7)
	require.NoError(t, err)
	assert.Equal(t, "crm", run.GetIntent().GetRun().GetRecipe().GetJob().GetProject())
	c := run.GetIntent().GetRun().GetRecipe().GetContainers()[0]
	assert.Equal(t, []string{"continuo-runtime", "run"}, c.GetCommand())
	require.Len(t, c.GetRoles(), 3)
	assert.Equal(t, "api_secret", c.GetRoles()[0].GetName())
	assert.Equal(t, "continuo-api-crm", c.GetRoles()[0].GetSecret())
	assert.Equal(t, "warehouse", c.GetRoles()[1].GetName())
	assert.Equal(t, "csv_source", c.GetRoles()[2].GetName())
}

// An intent of a kind the protocol does not carry is an error, never a Run
// with an empty recipe.
func TestIntentToProtoRefusesAKindItDoesNotCarry(t *testing.T) {
	_, err := intentToProto(domain.Intent{Number: 6, Kind: "pause", Attempt: uuid.New()}, 7)
	assert.ErrorContains(t, err, `"pause"`)
}
