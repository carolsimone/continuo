//go:build integration

package postgres_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A Claim is sent with the Job the worker may adopt for the attempt: the Job
// an execution-controller of an earlier version created for a task's attempt,
// named as the attempt's Job and labelled with app=dbt-job, its task and its
// number.
func TestWorkerIntents_AClaimNamesTheJobTheWorkerMayAdopt(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	d := handedAttempt(t, db)
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddClaim(ctx, acmeWorker, d.ID()))

	listed, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)

	require.NoError(t, err)
	require.Len(t, listed, 1)
	cmd := d.Command()
	assert.Equal(t, workerconn.AdoptableJob{Name: cmd.JobName,
		Labels: map[string]string{"app": "dbt-job", "task-id": cmd.TaskID, "attempt": strconv.Itoa(cmd.Attempt)}}, listed[0].Adoptable)
}
