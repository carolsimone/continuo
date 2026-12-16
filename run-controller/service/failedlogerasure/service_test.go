package failedlogerasure_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	"github.com/carolsimone/continuo/run-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

const (
	acme   = "acme"
	globex = "globex"
	reason = "ticket GDPR-12"
	admin  = "issuer|alice"
)

var created = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// fixture is the service under test over FakeUnitOfWork and the fake
// failure texts, with the lines it logs.
type fixture struct {
	unit  *uow.FakeUnitOfWork
	texts *uow.FakeFailureTexts
	svc   *failedlogerasure.Service
	logs  *bytes.Buffer
}

func newFixture(batchSize int) *fixture {
	f := &fixture{unit: &uow.FakeUnitOfWork{}, logs: &bytes.Buffer{}}
	f.texts = uow.NewFakeFailureTexts(f.unit.InTransaction)
	f.unit.FailureTextRepo = f.texts
	logger := slog.New(slog.NewJSONHandler(f.logs, nil))
	f.svc = failedlogerasure.New(func() uow.UnitOfWork { return f.unit }, batchSize, logger)
	return f
}

// run stores an ended run of tenant and returns its id.
func (f *fixture) run(tenant string, status run.RunStatus) uuid.UUID {
	id := uuid.New()
	f.texts.PutRun(tenant, id, status, created)
	return id
}

// failed stores a failed attempt of tenant's run holding a whole failure
// text and returns it.
func (f *fixture) failed(tenant string, runID uuid.UUID, ref failuretext.AttemptRef) failuretext.AttemptRef {
	f.texts.PutAttempt(uow.StoredAttemptText{
		TenantID: tenant, RunID: runID, Ref: ref, Status: run.AttemptFailed,
		Message: "duplicate key for bob@example.com", LogKey: "failed-logs/" + ref.String(), RunResultsURI: "s3://results/" + ref.String(),
	})
	return ref
}

func (f *fixture) holds(tenant string, ref failuretext.AttemptRef) bool {
	a, ok := f.texts.Attempt(tenant, ref)
	return ok && (a.Message != "" || a.LogKey != "" || a.RunResultsURI != "")
}

// logLines returns the lines the service logged, each decoded.
func (f *fixture) logLines(t *testing.T) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(f.logs.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(l), &m))
		lines = append(lines, m)
	}
	return lines
}

func attempt(n int32) failuretext.AttemptRef {
	return failuretext.AttemptRef{TaskID: uuid.New(), Attempt: n}
}

func tenantRequest(tenant string) failedlogerasure.TenantRequest {
	return failedlogerasure.TenantRequest{TenantID: tenant, Reason: reason, By: admin}
}

func TestEraseTenant_BlanksEveryAttemptOfTheTenantInBatchesAndLeavesOtherTenants(t *testing.T) {
	f := newFixture(2)
	acmeRun, globexRun := f.run(acme, run.RunStatusFailed), f.run(globex, run.RunStatusFailed)
	var acmeAttempts []failuretext.AttemptRef
	for i := range 5 {
		acmeAttempts = append(acmeAttempts, f.failed(acme, acmeRun, attempt(int32(i))))
	}
	theirs := f.failed(globex, globexRun, attempt(0))

	res, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

	require.NoError(t, err)
	assert.Equal(t, int64(5), res.FailureMessages)
	for _, ref := range acmeAttempts {
		assert.False(t, f.holds(acme, ref), "acme's attempt %s still holds failure text", ref)
	}
	assert.True(t, f.holds(globex, theirs), "globex's attempt lost its failure text")
	assert.False(t, f.unit.InTransaction(), "every batch's transaction ended")

	lines := f.logLines(t)
	require.Len(t, lines, 1)
	assert.Equal(t, "failed-log erasure", lines[0]["msg"])
	assert.Equal(t, acme, lines[0]["tenant_id"])
	assert.Equal(t, []any{"tenant " + acme}, lines[0]["named"])
	assert.InDelta(t, 5, lines[0]["failure_messages"], 0)
	assert.Equal(t, reason, lines[0]["reason"])
	assert.Equal(t, admin, lines[0]["user_id"])
}

func TestEraseTenant_ASecondFailedLogErasureCountsNothingAndLogsNothing(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	f.failed(acme, f.run(acme, run.RunStatusFailed), attempt(0))
	_, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))
	require.NoError(t, err)
	f.logs.Reset()

	res, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

	require.NoError(t, err)
	assert.Zero(t, res.FailureMessages)
	assert.Empty(t, f.logLines(t))
}

func TestEraseTenant_RefusesWhileARunOfTheTenantHasNotEnded(t *testing.T) {
	for _, status := range run.ActiveRunStatuses() {
		t.Run(string(status), func(t *testing.T) {
			f := newFixture(failedlogerasure.DefaultBatchSize)
			ref := f.failed(acme, f.run(acme, run.RunStatusFailed), attempt(0))
			open := f.run(acme, status)

			_, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

			require.ErrorIs(t, err, failuretext.ErrNotEnded)
			var refusal *failuretext.RunsNotEndedError
			require.True(t, errors.As(err, &refusal))
			assert.Equal(t, []uuid.UUID{open}, refusal.RunIDs)
			assert.Contains(t, err.Error(), open.String())
			assert.True(t, f.holds(acme, ref), "a refused failed-log erasure changes nothing")
			assert.Empty(t, f.logLines(t))
		})
	}
}

func TestEraseTenant_RefusalNamesTwentyRunsAndSaysThereAreMore(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	for range 25 {
		f.run(acme, run.RunStatusRunning)
	}

	_, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

	var refusal *failuretext.RunsNotEndedError
	require.True(t, errors.As(err, &refusal))
	assert.Len(t, refusal.RunIDs, 20)
	assert.True(t, refusal.More)
}

func TestEraseTenant_AnotherTenantsRunningRunDoesNotRefuse(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	ref := f.failed(acme, f.run(acme, run.RunStatusSucceeded), attempt(0))
	f.run(globex, run.RunStatusRunning)

	res, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

	require.NoError(t, err)
	assert.Equal(t, int64(1), res.FailureMessages)
	assert.False(t, f.holds(acme, ref))
}

func TestEraseTenant_DryRunCountsAndChangesNothing(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	runID := f.run(acme, run.RunStatusFailed)
	a, b := f.failed(acme, runID, attempt(0)), f.failed(acme, runID, attempt(1))
	f.texts.PutAttempt(uow.StoredAttemptText{TenantID: acme, RunID: runID, Ref: attempt(0), Status: run.AttemptSucceeded})
	req := tenantRequest(acme)
	req.DryRun = true

	res, err := f.svc.EraseTenant(context.Background(), req)

	require.NoError(t, err)
	assert.Equal(t, int64(2), res.FailureMessages)
	assert.True(t, f.holds(acme, a))
	assert.True(t, f.holds(acme, b))
	assert.Empty(t, f.logLines(t))
}

func TestEraseTenant_DryRunIsRefusedAsTheFailedLogErasureWouldBe(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	f.run(acme, run.RunStatusRunning)
	req := tenantRequest(acme)
	req.DryRun = true

	_, err := f.svc.EraseTenant(context.Background(), req)

	require.ErrorIs(t, err, failuretext.ErrNotEnded)
}

func TestEraseTenant_RefusesAnEmptyReason(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	ref := f.failed(acme, f.run(acme, run.RunStatusFailed), attempt(0))
	req := tenantRequest(acme)
	req.Reason = "  "

	_, err := f.svc.EraseTenant(context.Background(), req)

	require.ErrorIs(t, err, failuretext.ErrInvalid)
	assert.True(t, f.holds(acme, ref))
}

func TestEraseTenant_AFailingStoreFailsTheCall(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	f.texts.FailWith = errors.New("boom")

	_, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

	require.Error(t, err)
	assert.NotErrorIs(t, err, failuretext.ErrInvalid)
	assert.NotErrorIs(t, err, failuretext.ErrNotEnded)
}

// A failed-log erasure that an error stops once it has begun is logged, with
// the error, even when it erased nothing.
func TestEraseTenant_AFailedLogErasureAWriteErrorStopsIsLogged(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	f.texts.FailWritesWith = errors.New("boom")

	_, err := f.svc.EraseTenant(context.Background(), tenantRequest(acme))

	require.Error(t, err)
	lines := f.logLines(t)
	require.Len(t, lines, 1, "a failed-log erasure an error stopped is logged even when it erased nothing")
	assert.Contains(t, lines[0]["stopped_by"], "boom")
}

func attemptsRequest(tenant string, refs ...failuretext.AttemptRef) failedlogerasure.AttemptsRequest {
	return failedlogerasure.AttemptsRequest{TenantID: tenant, Attempts: refs, Reason: reason, By: admin}
}

func TestEraseAttempts_BlanksOnlyTheNamedAttempt(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	acmeRun := f.run(acme, run.RunStatusFailed)
	task := uuid.New()
	named := f.failed(acme, acmeRun, failuretext.AttemptRef{TaskID: task, Attempt: 3})
	sameTask := f.failed(acme, acmeRun, failuretext.AttemptRef{TaskID: task, Attempt: 2})
	other := f.failed(acme, acmeRun, attempt(3))
	theirs := f.failed(globex, f.run(globex, run.RunStatusFailed), failuretext.AttemptRef{TaskID: task, Attempt: 3})

	res, err := f.svc.EraseAttempts(context.Background(), attemptsRequest(acme, named))

	require.NoError(t, err)
	assert.Equal(t, int64(1), res.FailureMessages)
	assert.False(t, f.holds(acme, named))
	assert.True(t, f.holds(acme, sameTask), "another attempt of the task keeps its text")
	assert.True(t, f.holds(acme, other))
	assert.True(t, f.holds(globex, theirs), "globex's attempt of the same reference keeps its text")

	lines := f.logLines(t)
	require.Len(t, lines, 1)
	assert.Equal(t, []any{named.String()}, lines[0]["named"])
	assert.Equal(t, acme, lines[0]["tenant_id"])
	assert.Equal(t, reason, lines[0]["reason"])
	assert.Equal(t, admin, lines[0]["user_id"])
}

func TestEraseAttempts_ErasesAttemptZero(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	first := f.failed(acme, f.run(acme, run.RunStatusFailed), attempt(0))

	res, err := f.svc.EraseAttempts(context.Background(), attemptsRequest(acme, first))

	require.NoError(t, err)
	assert.Equal(t, int64(1), res.FailureMessages)
	assert.False(t, f.holds(acme, first))
}

func TestEraseAttempts_SkipsAnAttemptItDoesNotHoldAndCountsOnlyThoseThatHeldText(t *testing.T) {
	f := newFixture(2)
	runID := f.run(acme, run.RunStatusFailed)
	named := []failuretext.AttemptRef{
		f.failed(acme, runID, attempt(0)), f.failed(acme, runID, attempt(1)), f.failed(acme, runID, attempt(0)),
	}
	clean := attempt(0)
	f.texts.PutAttempt(uow.StoredAttemptText{TenantID: acme, RunID: runID, Ref: clean, Status: run.AttemptSucceeded})
	theirs := f.failed(globex, f.run(globex, run.RunStatusFailed), attempt(0))

	res, err := f.svc.EraseAttempts(context.Background(), attemptsRequest(acme, append(named, clean, attempt(4), theirs)...))

	require.NoError(t, err)
	assert.Equal(t, int64(3), res.FailureMessages)
	for _, ref := range named {
		assert.False(t, f.holds(acme, ref))
	}
	assert.True(t, f.holds(globex, theirs), "an attempt of another tenant named by acme is not acme's")

	again, err := f.svc.EraseAttempts(context.Background(), attemptsRequest(acme, named...))
	require.NoError(t, err)
	assert.Zero(t, again.FailureMessages)
}

func TestEraseAttempts_RefusesWhileANamedAttemptHasNotEnded(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	runID := f.run(acme, run.RunStatusRunning)
	ended := f.failed(acme, runID, attempt(0))
	open := attempt(1)
	f.texts.PutAttempt(uow.StoredAttemptText{TenantID: acme, RunID: runID, Ref: open, Status: run.AttemptRunning})

	_, err := f.svc.EraseAttempts(context.Background(), attemptsRequest(acme, ended, open))

	require.ErrorIs(t, err, failuretext.ErrNotEnded)
	assert.Contains(t, err.Error(), open.String()+" (running)")
	assert.True(t, f.holds(acme, ended), "a refused failed-log erasure changes nothing")
	assert.Empty(t, f.logLines(t))
}

func TestEraseAttempts_DryRunCountsAndChangesNothing(t *testing.T) {
	f := newFixture(failedlogerasure.DefaultBatchSize)
	ref := f.failed(acme, f.run(acme, run.RunStatusFailed), attempt(0))
	req := attemptsRequest(acme, ref, attempt(9))
	req.DryRun = true

	res, err := f.svc.EraseAttempts(context.Background(), req)

	require.NoError(t, err)
	assert.Equal(t, int64(1), res.FailureMessages)
	assert.True(t, f.holds(acme, ref))
	assert.Empty(t, f.logLines(t))
}

func TestEraseAttempts_RefusesAMalformedRequest(t *testing.T) {
	ref := attempt(0)
	cases := map[string]failedlogerasure.AttemptsRequest{
		"no reason":        {TenantID: acme, Attempts: []failuretext.AttemptRef{ref}},
		"no attempt":       {TenantID: acme, Reason: reason},
		"negative attempt": {TenantID: acme, Reason: reason, Attempts: []failuretext.AttemptRef{{TaskID: ref.TaskID, Attempt: -1}}},
		"no task id":       {TenantID: acme, Reason: reason, Attempts: []failuretext.AttemptRef{{Attempt: 1}}},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(failedlogerasure.DefaultBatchSize)
			f.failed(acme, f.run(acme, run.RunStatusFailed), ref)

			_, err := f.svc.EraseAttempts(context.Background(), req)

			require.ErrorIs(t, err, failuretext.ErrInvalid)
			assert.True(t, f.holds(acme, ref))
		})
	}
}
