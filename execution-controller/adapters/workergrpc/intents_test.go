package workergrpc

import (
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

// A Run's recipe crosses with every part of each container, the single keys
// of Secrets it names included, in order.
func TestIntentToProtoCarriesTheRecipesSecretKeys(t *testing.T) {
	r := recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: "job-1"}, Containers: []recipe.Container{{
		Name: "python-job", Image: "acme/crm@sha256:aa", Command: []string{"continuo-runtime", "run"},
		Env: []recipe.EnvVar{{Name: "NODE_ID", Value: "analytics.churn"}}, Secrets: []string{"continuo-warehouse"},
		SecretKeys: []recipe.SecretKey{
			{Env: "AWS_ACCESS_KEY_ID", Secret: "continuo-job-s3", Key: "s3-access-key-id"},         //nolint:gosec // G101: names of a Secret and its key, not a value
			{Env: "AWS_SECRET_ACCESS_KEY", Secret: "continuo-job-s3", Key: "s3-secret-access-key"}, //nolint:gosec // G101: names of a Secret and its key, not a value
		},
		Profile: recipe.ProfileBaseWritableRoot,
	}}}
	run, err := intentToProto(domain.Intent{Number: 3, Kind: domain.IntentKindRun, Attempt: uuid.New(), StartBy: time.Now(), Recipe: r}, 7)
	require.NoError(t, err)
	c := run.GetIntent().GetRun().GetRecipe().GetContainers()[0]
	assert.Equal(t, []string{"continuo-runtime", "run"}, c.GetCommand())
	require.Len(t, c.GetSecretKeys(), 2)
	assert.Equal(t, "AWS_ACCESS_KEY_ID", c.GetSecretKeys()[0].GetEnv())
	assert.Equal(t, "continuo-job-s3", c.GetSecretKeys()[0].GetSecret())
	assert.Equal(t, "s3-access-key-id", c.GetSecretKeys()[0].GetKey())
	assert.Equal(t, "AWS_SECRET_ACCESS_KEY", c.GetSecretKeys()[1].GetEnv())
	assert.Equal(t, "s3-secret-access-key", c.GetSecretKeys()[1].GetKey())
}

// An intent of a kind the protocol does not carry is an error, never a Run
// with an empty recipe.
func TestIntentToProtoRefusesAKindItDoesNotCarry(t *testing.T) {
	_, err := intentToProto(domain.Intent{Number: 6, Kind: "pause", Attempt: uuid.New()}, 7)
	assert.ErrorContains(t, err, `"pause"`)
}
