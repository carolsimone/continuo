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

// An intent of a kind the protocol does not carry is an error, never a Run
// with an empty recipe.
func TestIntentToProtoRefusesAKindItDoesNotCarry(t *testing.T) {
	_, err := intentToProto(domain.Intent{Number: 6, Kind: "pause", Attempt: uuid.New()}, 7)
	assert.ErrorContains(t, err, `"pause"`)
}
