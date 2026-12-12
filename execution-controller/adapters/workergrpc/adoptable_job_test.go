package workergrpc

import (
	"testing"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A Claim carries the Job the worker may adopt for the attempt, a Job an
// execution-controller of an earlier version created itself: its name and
// the labels it carries.
func TestAClaimCarriesTheJobTheWorkerMayAdopt(t *testing.T) {
	attempt := uuid.New()
	job := domain.AdoptableJob{Name: "dbt-public-orders-1a2b3c4d",
		Labels: map[string]string{"app": "dbt-job", "task-id": "0d2a5f6e-4c1b-4c33-9a43-2f1b4bb1c2d0", "attempt": "0"}}

	claim, err := intentToProto(domain.Intent{Number: 5, Kind: domain.IntentKindClaim, Attempt: attempt, Adoptable: job}, 7)

	require.NoError(t, err)
	got := claim.GetIntent().GetClaim()
	assert.Equal(t, attempt.String(), got.GetAttempt())
	assert.Equal(t, job.Name, got.GetAdoptableJob().GetName())
	assert.Equal(t, job.Labels, got.GetAdoptableJob().GetLabels())
}
