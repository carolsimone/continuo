package failedlogerasure_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/adapters/memory"
	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/service/failedlogerasure"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

const tenant = events.DefaultTenantID

var (
	base   = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	caller = failedlogerasure.Caller{TenantID: tenant, UserID: "u-admin"}
)

type world struct {
	store *memory.Store
	svc   *failedlogerasure.Service
	logs  *bytes.Buffer
}

func newWorld(t *testing.T, batch int) *world {
	t.Helper()
	store := memory.NewStore()
	logs := &bytes.Buffer{}
	svc := failedlogerasure.New(failedlogerasure.Deps{
		NewUoW:       func() uow.UnitOfWork { return memory.NewUnitOfWork(store) },
		Remediations: store.RemediationRepository(),
		Logger:       slog.New(slog.NewJSONHandler(logs, nil)),
		Batch:        batch,
	})
	return &world{store: store, svc: svc, logs: logs}
}

// round records a round of the tenant's release with one try,
// in status.
func (w *world) round(t *testing.T, tenantID, release string, round int, status remediation.RemediationStatus) remediation.Remediation {
	t.Helper()
	ctx := context.Background()
	r := remediation.Remediation{
		ID: uuid.New(), TenantID: tenantID, ReleaseID: release, Round: round, Flow: "rejected-release",
		Status: remediation.StatusRunning, TriggerPayload: []byte(`{}`), TriggerMessageID: "1-0",
		CreatedAt: base.Add(time.Duration(round) * time.Minute), UpdatedAt: base,
	}
	repo := w.store.RemediationRepository()
	created, err := repo.Create(ctx, r)
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, repo.SaveTry(ctx, remediation.Try{
		RemediationID: r.ID, Try: 1, Status: remediation.TryFailed, DeadlineAt: base, CreatedAt: base, UpdatedAt: base,
	}))
	r.CurrentTry = 1
	r.Status = status
	require.NoError(t, repo.SaveRemediation(ctx, r))
	return r
}

// failedFix records a try of the release's round whose release check failed:
// two nodes, the first handed over with a message, the second failed by the
// check, a verify error and the check's own error.
func (w *world) failedFix(t *testing.T, r remediation.Remediation, try int) {
	t.Helper()
	ctx := context.Background()
	repo := w.store.FixRepository()
	checks := []fix.ReleaseCheck{{Project: "svc", Kind: "dbt", CheckID: "chk-" + r.ReleaseID, Phase: fix.PhaseQueued}}
	require.NoError(t, repo.Upsert(ctx, fix.Fix{
		Source: "validation", ReleaseID: r.ReleaseID, RemediationID: r.ID.String(), Round: r.Round, Try: try,
		NodeID: "model.p.orders", ResolvedNodeIDs: []string{"model.p.orders", "model.p.users"},
		Status: fix.StatusVerifying, ReleaseChecks: checks, CreatedAt: base,
		Edits: []fix.FileEdit{{Path: "models/orders.sql", ContentURI: "s3://c", DiffURI: "s3://d"}},
		NodeOutcomes: map[string]fix.NodeOutcome{
			"model.p.orders": {Status: fix.StatusVerifying},
			"model.p.users":  {Status: fix.StatusSkipped, Reason: "the row ann@acme.com failed", Code: model.HandoverReasonDeclined},
		},
	}))
	id := w.fixID(t, r.ReleaseID, try)
	checks[0].Phase, checks[0].Error = fix.PhaseFailed, "model.p.orders: ann@acme.com is not unique"
	hit, err := repo.MarkVerifyFailed(ctx, id, "release check chk failed: ann@acme.com", checks)
	require.NoError(t, err)
	require.True(t, hit)
}

func (w *world) fixID(t *testing.T, release string, try int) string {
	t.Helper()
	for _, f := range w.store.Fixes() {
		if f.Fix.ReleaseID == release && f.Fix.Try == try {
			return f.ID
		}
	}
	require.Failf(t, "no fix", "%s try %d", release, try)
	return ""
}

func (w *world) fixByID(t *testing.T, id string) memory.StoredFix {
	t.Helper()
	for _, f := range w.store.Fixes() {
		if f.ID == id {
			return f
		}
	}
	require.Failf(t, "no fix", "id %s", id)
	return memory.StoredFix{}
}

func (w *world) fixOf(t *testing.T, release string, try int) memory.StoredFix {
	t.Helper()
	return w.fixByID(t, w.fixID(t, release, try))
}

func (w *world) hasRemediation(t *testing.T, id uuid.UUID) bool {
	t.Helper()
	_, err := w.store.RemediationRepository().Get(context.Background(), id)
	return err == nil
}

// requireErased checks that the fix row keeps everything but its failure text.
func requireErased(t *testing.T, f memory.StoredFix) {
	t.Helper()
	assert.Empty(t, f.VerifyError)
	assert.Equal(t, map[string]fix.NodeOutcome{
		"model.p.orders": {Status: fix.StatusFailed},
		"model.p.users":  {Status: fix.StatusSkipped, Code: model.HandoverReasonDeclined},
	}, f.Fix.NodeOutcomes, "statuses and codes stay")
	require.Len(t, f.Fix.ReleaseChecks, 1)
	assert.Empty(t, f.Fix.ReleaseChecks[0].Error)
	assert.Equal(t, fix.PhaseFailed, f.Fix.ReleaseChecks[0].Phase)
	assert.Equal(t, fix.StatusFailed, f.Fix.Status)
	assert.Equal(t, "models/orders.sql", f.Fix.Edits[0].Path, "the edits stay")
}

// requireWhole checks that the fix row keeps its failure text.
func requireWhole(t *testing.T, f memory.StoredFix) {
	t.Helper()
	assert.Equal(t, "release check chk failed: ann@acme.com", f.VerifyError)
	assert.Equal(t, "the row ann@acme.com failed", f.Fix.NodeOutcomes["model.p.users"].Reason)
	assert.Equal(t, "model.p.orders: ann@acme.com is not unique", f.Fix.ReleaseChecks[0].Error)
}

func TestEraseTenant_ErasesEveryFixsTextAndDeletesTheEndedRounds(t *testing.T) {
	w := newWorld(t, 0)
	ctx := context.Background()
	done := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	failed := w.round(t, tenant, "rel-8", 1, remediation.StatusSystemFailure)
	other := w.round(t, "globex", "rel-9", 1, remediation.StatusDone)
	w.failedFix(t, done, 1)
	w.failedFix(t, failed, 1)

	got, err := w.svc.EraseTenant(ctx, caller, tenant, "ticket 42", false)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureLines: 2, FailureMessages: 4 + 2}, got,
		"a hand-over message per fix; a verify error and a check error per fix, and two rounds")
	requireErased(t, w.fixOf(t, "rel-7", 1))
	requireErased(t, w.fixOf(t, "rel-8", 1))
	assert.False(t, w.hasRemediation(t, done.ID))
	assert.False(t, w.hasRemediation(t, failed.ID))
	assert.Empty(t, w.store.Tries(done.ID), "a round's tries go with it")
	assert.Empty(t, w.fixOf(t, "rel-7", 1).Fix.RemediationID, "the fix stays, with no remediation")
	assert.True(t, w.hasRemediation(t, other.ID), "another tenant's round stays")

	var line map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(w.logs.Bytes()), &line), "one log line")
	assert.Equal(t, "failed-log erasure", line["msg"])
	assert.Equal(t, tenant, line["tenant_id"])
	assert.Equal(t, []any{"tenant default"}, line["named"])
	assert.Equal(t, "ticket 42", line["reason"])
	assert.Equal(t, "u-admin", line["user_id"])
	assert.EqualValues(t, 2, line["failure_lines"])
	assert.EqualValues(t, 6, line["failure_messages"])
	assert.EqualValues(t, 0, line["failed_log_copies"])

	w.logs.Reset()
	again, err := w.svc.EraseTenant(ctx, caller, tenant, "ticket 42", false)
	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{}, again, "a second call erases nothing more")
	assert.Empty(t, w.logs.String(), "a failed-log erasure that changed nothing logs nothing")
}

func TestEraseTenant_DryRunCountsAndChangesNothing(t *testing.T) {
	w := newWorld(t, 0)
	done := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	w.failedFix(t, done, 1)

	got, err := w.svc.EraseTenant(context.Background(), caller, tenant, "ticket 42", true)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureLines: 1, FailureMessages: 3}, got)
	requireWhole(t, w.fixOf(t, "rel-7", 1))
	assert.True(t, w.hasRemediation(t, done.ID))
	assert.Empty(t, w.logs.String())
}

func TestEraseTenant_IsRefusedWhileARoundRunsAndNamesIt(t *testing.T) {
	w := newWorld(t, 0)
	done := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	w.failedFix(t, done, 1)
	w.round(t, tenant, "rel-8", 2, remediation.StatusRunning)

	for _, dryRun := range []bool{true, false} {
		_, err := w.svc.EraseTenant(context.Background(), caller, tenant, "ticket 42", dryRun)

		var running *failedlogerasure.RoundRunningError
		require.ErrorAs(t, err, &running)
		assert.Equal(t, failedlogerasure.RoundRunningError{ReleaseID: "rel-8", Round: 2}, *running)
		assert.Contains(t, err.Error(), "round 2 of release rel-8")
	}
	requireWhole(t, w.fixOf(t, "rel-7", 1))
	assert.True(t, w.hasRemediation(t, done.ID))
}

func TestEraseTenant_OfAnotherTenantLeavesTheInstallsFixes(t *testing.T) {
	w := newWorld(t, 0)
	mine := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	w.failedFix(t, mine, 1)
	theirs := w.round(t, "globex", "rel-9", 1, remediation.StatusDone)

	got, err := w.svc.EraseTenant(context.Background(), failedlogerasure.Caller{TenantID: "globex"}, "globex", "ticket 42", false)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureMessages: 1}, got, "the fix table holds the default tenant only")
	requireWhole(t, w.fixOf(t, "rel-7", 1))
	assert.True(t, w.hasRemediation(t, mine.ID))
	assert.False(t, w.hasRemediation(t, theirs.ID))
}

func TestEraseTenant_RefusesAnArgumentThatNamesNothingValid(t *testing.T) {
	w := newWorld(t, 0)
	for name, call := range map[string]func() error{
		"empty reason": func() error {
			_, err := w.svc.EraseTenant(context.Background(), caller, tenant, "  ", false)
			return err
		},
		"another tenant": func() error {
			_, err := w.svc.EraseTenant(context.Background(), caller, "globex", "ticket 42", false)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, call(), failedlogerasure.ErrInvalidArgument)
		})
	}
}

func TestEraseTenant_RewritesFixesInBatches(t *testing.T) {
	w := newWorld(t, 2)
	for i := 1; i <= 5; i++ {
		r := w.round(t, tenant, "rel-"+strings.Repeat("x", i), 1, remediation.StatusDone)
		w.failedFix(t, r, 1)
	}

	got, err := w.svc.EraseTenant(context.Background(), caller, tenant, "ticket 42", false)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureLines: 5, FailureMessages: 10 + 5}, got)
	for _, f := range w.store.Fixes() {
		requireErased(t, f)
	}
	assert.Empty(t, w.store.Remediations(), "every round is deleted, two per delete")
}

func TestErasePrecedents_ErasesOnlyTheNamedNodeInTheReleasesFixes(t *testing.T) {
	w := newWorld(t, 0)
	ctx := context.Background()
	named := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	other := w.round(t, tenant, "rel-8", 1, remediation.StatusDone)
	w.failedFix(t, named, 1)
	w.failedFix(t, other, 1)

	got, err := w.svc.ErasePrecedents(ctx, caller, []failedlogerasure.PrecedentRef{{ReleaseID: "rel-7", NodeID: "model.p.orders"}}, "ticket 42", false)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureMessages: 2 + 1}, got, "orders has no message; the fix's verify error and check error, and the round")
	f := w.fixOf(t, "rel-7", 1)
	assert.Empty(t, f.VerifyError)
	assert.Empty(t, f.Fix.ReleaseChecks[0].Error)
	assert.Equal(t, "the row ann@acme.com failed", f.Fix.NodeOutcomes["model.p.users"].Reason, "another node keeps its message")
	requireWhole(t, w.fixOf(t, "rel-8", 1))
	assert.False(t, w.hasRemediation(t, named.ID))
	assert.True(t, w.hasRemediation(t, other.ID), "another release's round stays")

	got, err = w.svc.ErasePrecedents(ctx, caller, []failedlogerasure.PrecedentRef{
		{ReleaseID: "rel-7", NodeID: "model.p.users"}, {ReleaseID: "rel-7", NodeID: "model.p.users"},
	}, "ticket 43", false)
	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureLines: 1}, got, "a node named twice counts once")
	requireErased(t, w.fixOf(t, "rel-7", 1))
	assert.Contains(t, w.logs.String(), `"named":["rel-7/model.p.users","rel-7/model.p.users"]`)
}

func TestErasePrecedents_IsRefusedWhileARoundOfANamedReleaseRuns(t *testing.T) {
	w := newWorld(t, 0)
	ended := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	w.failedFix(t, ended, 1)
	w.round(t, tenant, "rel-7", 2, remediation.StatusRunning)
	w.round(t, tenant, "rel-8", 1, remediation.StatusRunning)

	_, err := w.svc.ErasePrecedents(context.Background(), caller, []failedlogerasure.PrecedentRef{
		{ReleaseID: "rel-6", NodeID: "model.p.orders"}, {ReleaseID: "rel-7", NodeID: "model.p.orders"},
	}, "ticket 42", false)

	var running *failedlogerasure.RoundRunningError
	require.ErrorAs(t, err, &running)
	assert.Equal(t, failedlogerasure.RoundRunningError{ReleaseID: "rel-7", Round: 2}, *running)
	requireWhole(t, w.fixOf(t, "rel-7", 1))
	assert.True(t, w.hasRemediation(t, ended.ID), "nothing is erased before the refusal")

	got, err := w.svc.ErasePrecedents(context.Background(), caller, []failedlogerasure.PrecedentRef{{ReleaseID: "rel-6", NodeID: "model.p.orders"}}, "ticket 42", false)
	require.NoError(t, err, "a round of a release not named does not refuse")
	assert.Equal(t, failedlogerasure.Result{}, got)
}

func TestErasePrecedents_RefusesAMalformedRequest(t *testing.T) {
	w := newWorld(t, 0)
	for name, refs := range map[string][]failedlogerasure.PrecedentRef{
		"no precedent": nil,
		"no release":   {{NodeID: "model.p.orders"}},
		"no node":      {{ReleaseID: "rel-7", NodeID: " "}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := w.svc.ErasePrecedents(context.Background(), caller, refs, "ticket 42", false)
			require.ErrorIs(t, err, failedlogerasure.ErrInvalidArgument)
		})
	}
	_, err := w.svc.ErasePrecedents(context.Background(), caller, []failedlogerasure.PrecedentRef{{ReleaseID: "rel-7", NodeID: "n"}}, "", false)
	require.ErrorIs(t, err, failedlogerasure.ErrInvalidArgument)
}

// A failed-log erasure that a failure stops is still logged, with the error that
// stopped it and what it erased before, so the record of a failed-log erasure is never
// lost.
func TestEraseTenant_AnFailedLogErasureAFailureStopsIsLogged(t *testing.T) {
	w := newWorld(t, 1)
	done := w.round(t, tenant, "rel-7", 1, remediation.StatusDone)
	w.failedFix(t, done, 1)
	w.store.FailNextCommit()

	_, err := w.svc.EraseTenant(context.Background(), caller, tenant, "ticket 42", false)

	require.Error(t, err)
	var line map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(w.logs.Bytes()), &line), "one log line")
	assert.Equal(t, "failed-log erasure", line["msg"])
	assert.Equal(t, "ticket 42", line["reason"])
	assert.NotEmpty(t, line["stopped_by"], "the line names the error that stopped it")
}
