//go:build integration

package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/agent-remediation/service/failedlogerasure"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// storedTrigger is a heal trigger as a fix row's trigger_payload holds it:
// two failing nodes, the second judged unfixable, with the fields a failure
// line sits among.
const storedTrigger = `{"source":"validation","release_id":"%s","round":1,"repo":"acme/demo","nodes":[
	{"node_id":"model.a","category":"logic","error_signature":"sig-a","reason":"why","error_excerpt":"ann@acme.com is not unique","dbt_log_uri":"s3://logs/a","file_path":"models/a.sql"},
	{"node_id":"model.b","category":"infra_transient","error_signature":"sig-b","reason":"infra:refused","error_excerpt":"connection refused","dbt_log_uri":"s3://logs/b","unfixable":{"reason":"classifier_infra","detail":"connection refused"}}]}`

// failedLogErasureDB is the integration database with the fix and remediation rows a
// test writes deleted after it.
func failedLogErasureDB(t *testing.T) *sqlx.DB {
	t.Helper()
	db := newTestDB(t)
	var existing int
	require.NoError(t, db.GetContext(context.Background(), &existing, `SELECT count(*) FROM remediation`))
	require.Zero(t, existing, "refusing non-empty test database: remediation contains pre-existing rows")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var ids []string
		if assert.NoError(t, db.SelectContext(ctx, &ids, `SELECT id FROM remediation`)) && len(ids) > 0 {
			_, err := db.ExecContext(ctx, `DELETE FROM remediation WHERE id = ANY($1::uuid[])`, pq.Array(ids))
			assert.NoError(t, err)
		}
	})
	return db
}

// seedTriggerFix records a fix of the release whose row stores storedTrigger,
// with model.b handed over, and returns its id.
func seedTriggerFix(t *testing.T, db *sqlx.DB, release, remediationID string) string {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, NewFixRepository(db, nil).Upsert(ctx, fix.Fix{
		Source: "validation", ReleaseID: release, RemediationID: remediationID, Round: 1, Try: 1, NodeID: "model.a",
		Status: fix.StatusSkipped, CreatedAt: contractBase,
		NodeOutcomes: map[string]fix.NodeOutcome{
			"model.b": {Status: fix.StatusSkipped, Reason: "connection refused", Code: model.HandoverReasonClassifierInfra},
		},
	}))
	var id string
	require.NoError(t, db.GetContext(ctx, &id, `SELECT id FROM fix WHERE release_id = $1`, release))
	_, err := db.ExecContext(ctx, `UPDATE fix SET trigger_payload = $2::jsonb WHERE id = $1`, id, fmt.Sprintf(storedTrigger, release))
	require.NoError(t, err)
	return id
}

// triggerJSON is the stored trigger of the fix row, as jsonb returns it.
func triggerJSON(t *testing.T, db *sqlx.DB, id string) string {
	t.Helper()
	var payload string
	require.NoError(t, db.GetContext(context.Background(), &payload, `SELECT trigger_payload::text FROM fix WHERE id = $1`, id))
	return payload
}

// TestFailureTextRepository_ReadsAndRewritesTheFailureLinesOfAStoredHealTrigger:
// a list reads each node's failure line from the stored trigger, and a save
// that blanks one node's line removes its error_excerpt and empties its
// unfixable detail, keeping every other field and the other node's line.
func TestFailureTextRepository_ReadsAndRewritesTheFailureLinesOfAStoredHealTrigger(t *testing.T) {
	db := failedLogErasureDB(t)
	ctx := context.Background()
	id := seedTriggerFix(t, db, "rel-trigger", "")

	var text fix.FailureText
	inTx(t, db, func(repo repository.FailureTextRepository) {
		list, err := repo.ListFailureText(ctx, repository.FailureTextFilter{ReleaseID: "rel-trigger"})
		require.NoError(t, err)
		require.Len(t, list, 1)
		text = list[0]
	})
	assert.Equal(t, []fix.TriggerLine{
		{NodeID: "model.a", Excerpt: "ann@acme.com is not unique"},
		{NodeID: "model.b", Excerpt: "connection refused", UnfixableDetail: "connection refused"},
	}, text.TriggerLines)

	erased, counted := text.EraseNodes([]string{"model.b"})
	assert.Equal(t, fix.Erased{FailureLines: 2}, counted)
	inTx(t, db, func(repo repository.FailureTextRepository) {
		require.NoError(t, repo.SaveFailureText(ctx, erased))
	})

	assert.JSONEq(t, `{"source":"validation","release_id":"rel-trigger","round":1,"repo":"acme/demo","nodes":[
		{"node_id":"model.a","category":"logic","error_signature":"sig-a","reason":"why","error_excerpt":"ann@acme.com is not unique","dbt_log_uri":"s3://logs/a","file_path":"models/a.sql"},
		{"node_id":"model.b","category":"infra_transient","error_signature":"sig-b","reason":"infra:refused","dbt_log_uri":"s3://logs/b","unfixable":{"reason":"classifier_infra","detail":""}}]}`,
		triggerJSON(t, db, id))
	got, err := NewFixRepository(db, nil).Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, fix.NodeOutcome{Status: fix.StatusSkipped, Code: model.HandoverReasonClassifierInfra}, got.NodeOutcomes["model.b"])

	mismatched := erased
	mismatched.TriggerLines = []fix.TriggerLine{{NodeID: "model.b"}, {NodeID: "model.a"}}
	u := NewUnitOfWork(db, slog.New(slog.DiscardHandler), nil)
	require.NoError(t, u.Begin(ctx))
	defer func() { _ = u.Rollback() }()
	require.Error(t, u.FailureTextRepo().SaveFailureText(ctx, mismatched), "a line is written only over its own node")
}

func inTx(t *testing.T, db *sqlx.DB, fn func(repo repository.FailureTextRepository)) {
	t.Helper()
	u := NewUnitOfWork(db, slog.New(slog.DiscardHandler), nil)
	require.NoError(t, u.Begin(context.Background()))
	fn(u.FailureTextRepo())
	require.NoError(t, u.Commit())
}

// TestFailedLogErasure_ErasesStoredFailureTextAndEndedRoundsInPostgres runs failed-log
// failed-log erasure on the real database: a precedent's failed-log erasure blanks its node's line
// in the stored trigger of its release's fix, leaves the other node and the
// other release, and deletes the release's ended round; the tenant's failed-log erasure
// then blanks the rest, and a second one erases nothing.
func TestFailedLogErasure_ErasesStoredFailureTextAndEndedRoundsInPostgres(t *testing.T) {
	db := failedLogErasureDB(t)
	ctx := context.Background()
	remediations := NewRemediationRepository(db)
	svc := failedlogerasure.New(failedlogerasure.Deps{
		NewUoW:       func() uow.UnitOfWork { return NewUnitOfWork(db, slog.New(slog.DiscardHandler), nil) },
		Remediations: remediations,
		Logger:       slog.New(slog.DiscardHandler),
		Batch:        1,
	})
	ended := newRemediation("rel-pg-a", 1, contractBase)
	ended.Status = remediation.StatusDone
	created, err := remediations.Create(ctx, ended)
	require.NoError(t, err)
	require.True(t, created)
	a := seedTriggerFix(t, db, "rel-pg-a", ended.ID.String())
	b := seedTriggerFix(t, db, "rel-pg-b", "")
	caller := failedlogerasure.Caller{TenantID: "default", UserID: "u-admin"}

	got, err := svc.ErasePrecedents(ctx, caller, []failedlogerasure.PrecedentRef{{ReleaseID: "rel-pg-a", NodeID: "model.a"}}, "ticket 42", false)
	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureLines: 1, FailureMessages: 1}, got, "model.a's trigger line, and the round")
	assert.NotContains(t, triggerJSON(t, db, a), "ann@acme.com")
	assert.Contains(t, triggerJSON(t, db, a), "connection refused", "the other node keeps its line")
	assert.Contains(t, triggerJSON(t, db, b), "ann@acme.com", "another release is left")
	_, err = remediations.Get(ctx, ended.ID)
	require.ErrorIs(t, err, repository.ErrRemediationNotFound)
	assert.Empty(t, fixRemediationOf(t, db, a))

	got, err = svc.EraseTenant(ctx, caller, "default", "ticket 42", false)
	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureLines: 2 + 2 + 1}, got,
		"rel-pg-a: model.b's line and message; rel-pg-b: both lines and model.b's message")
	for _, id := range []string{a, b} {
		payload := triggerJSON(t, db, id)
		assert.NotContains(t, payload, "ann@acme.com")
		assert.NotContains(t, payload, "connection refused")
		assert.Contains(t, payload, "s3://logs/a", "the rest of the trigger stays")
	}

	again, err := svc.EraseTenant(ctx, caller, "default", "ticket 42", false)
	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{}, again)

	running := newRemediation("rel-pg-c", 4, contractBase)
	running.ID = uuid.New()
	_, err = remediations.Create(ctx, running)
	require.NoError(t, err)
	_, err = svc.EraseTenant(ctx, caller, "default", "ticket 42", false)
	var refused *failedlogerasure.RoundRunningError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, failedlogerasure.RoundRunningError{ReleaseID: "rel-pg-c", Round: 4}, *refused)
}
