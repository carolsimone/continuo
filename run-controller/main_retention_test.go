package main

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgretention "github.com/carolsimone/continuo/pkg/retention"
	"github.com/carolsimone/continuo/run-controller/config"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// The retention sweeper deletes the query lists older than their own setting,
// whatever RETENTION_DAYS is.
func TestRetentionTargets_DeleteTheQueryListsAfterTheirOwnDays(t *testing.T) {
	ctx, taskID := context.Background(), uuid.New()
	attempts := &repositorytest.FakeAttempts{}
	for number, age := range []time.Duration{31 * 24 * time.Hour, 29 * 24 * time.Hour} {
		telemetry := run.AttemptTelemetry{Measured: model.NodeTelemetry{Queries: []model.ListedQuery{{Position: 1, Kind: "SELECT"}}}}
		attempt := run.Attempt{TaskID: taskID, Number: int32(number), Status: run.AttemptSucceeded, Telemetry: &telemetry}
		require.NoError(t, attempts.AddAttempts(ctx, []run.Attempt{attempt}))
		require.NoError(t, attempts.SaveAttempt(ctx, attempt, time.Now().Add(-age)))
	}
	newUoW := func() uow.UnitOfWork { return &uow.FakeUnitOfWork{QueryListRepo: attempts} }

	targets := retentionTargets(config.Config{RetentionDays: 7, QueryListRetention: 30 * 24 * time.Hour}, nil, newUoW, slog.New(slog.DiscardHandler))

	i := slices.IndexFunc(targets, func(target pkgretention.Target) bool { return target.Name == "attempt_query_lists" })
	require.GreaterOrEqual(t, i, 0, "the sweeper has a target for the query lists")
	require.Equal(t, 30*24*time.Hour, targets[i].Retention)
	deleted, err := targets[i].Prune(ctx, targets[i].Retention, 10)
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
	old, err := attempts.GetAttemptQueries(ctx, "", taskID, 0)
	require.NoError(t, err)
	assert.True(t, old.ListDeleted)
}
