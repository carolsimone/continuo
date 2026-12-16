package failedlogerasure_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/identity"
)

// world is a failed-log erasure service over a fake store and an object store in
// memory, with the log lines it wrote.
type world struct {
	store   *fakes.FakeFailedLogErasureStore
	objects *fakes.FakeFailedLogObjects
	logs    *bytes.Buffer
	svc     *failedlogerasure.Service
}

func newWorld(t *testing.T, pageSize int) *world {
	t.Helper()
	w := &world{store: fakes.NewFakeFailedLogErasureStore(), objects: fakes.NewFakeFailedLogObjects(), logs: &bytes.Buffer{}}
	w.svc = failedlogerasure.New(failedlogerasure.Deps{
		Store: w.store, Objects: w.objects,
		Logger: slog.New(slog.NewJSONHandler(w.logs, nil)), PageSize: pageSize,
	})
	return w
}

// put stores d and the objects its failure text names.
func (w *world) put(t *testing.T, d *model.Deployment) *model.Deployment {
	t.Helper()
	w.store.Put(t, d)
	text := d.FailureText()
	for _, addr := range append(text.Logs, text.ResultBlocks...) {
		w.objects.Put(t, addr)
	}
	return d
}

// kept reports whether the object store still holds addr.
func (w *world) kept(t *testing.T, addr string) bool {
	t.Helper()
	return w.objects.Stored(t, addr)
}

// erased reports whether the store holds d with no failure text and none of
// its objects is left.
func (w *world) erased(t *testing.T, d *model.Deployment) bool {
	t.Helper()
	held, ok := w.store.Get(d.ID())
	require.True(t, ok)
	text := d.FailureText()
	for _, addr := range append(text.Logs, text.ResultBlocks...) {
		if w.kept(t, addr) {
			return false
		}
	}
	return held.FailureText().Empty()
}

// whole reports whether the store holds d with its failure text and every
// object it names.
func (w *world) whole(t *testing.T, d *model.Deployment) bool {
	t.Helper()
	held, ok := w.store.Get(d.ID())
	require.True(t, ok)
	text := d.FailureText()
	for _, addr := range append(text.Logs, text.ResultBlocks...) {
		if !w.kept(t, addr) {
			return false
		}
	}
	return assert.ObjectsAreEqual(text, held.FailureText())
}

// lines are the failed-log erasure log lines w's service wrote.
func (w *world) lines(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(w.logs.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(l), &m))
		if m["msg"] == failedlogerasure.LogMessage {
			out = append(out, m)
		}
	}
	return out
}

// asAdmin is the context of a call of tenant acme by the admin
// "admin@ops", as the gRPC server's identity interceptor builds it.
func asAdmin(t *testing.T) context.Context {
	t.Helper()
	in := metadata.NewIncomingContext(context.Background(), metadata.Pairs(identity.MetadataKey, "admin@ops"))
	var ctx context.Context
	_, err := identity.UnaryServerInterceptor()(in, nil, &grpc.UnaryServerInfo{}, func(c context.Context, _ any) (any, error) {
		ctx = c
		return nil, nil
	})
	require.NoError(t, err)
	return identity.WithTenant(ctx, "acme")
}

var reason = failedlogerasure.Request{Reason: "ticket GDPR-12"}

// A tenant's failed-log erasure deletes every failed-log copy and result block of the
// tenant's deployments and blanks their failure text, and leaves another
// tenant's whole; a second call erases nothing more.
func TestEraseTenant_ErasesEveryDeploymentOfTheTenantAndNoOther(t *testing.T) {
	w := newWorld(t, 0)
	ctx := asAdmin(t)
	acme := []*model.Deployment{
		w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone)),
		w.put(t, portstest.FailedAttempt("acme", uuid.New(), 2, model.StatusDone)),
		w.put(t, portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)),
		w.put(t, portstest.FailedLeg("acme", model.ModeCompile, "rel-7", "shop", model.StatusFailed)),
	}
	globex := []*model.Deployment{
		w.put(t, portstest.FailedAttempt("globex", uuid.New(), 0, model.StatusDone)),
		w.put(t, portstest.FailedLeg("globex", model.ModeValidation, "rel-9", "model.shop.fct_orders", model.StatusDone)),
	}
	w.store.Connect(t, "globex", "edge", true)

	got, err := w.svc.EraseTenant(ctx, "acme", reason)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailedLogCopies: 4, FailureMessages: 4, DeploymentsErased: 4}, got)
	for _, d := range acme {
		assert.True(t, w.erased(t, d), "acme's deployment %s", d.ID())
	}
	for _, d := range globex {
		assert.True(t, w.whole(t, d), "globex's deployment %s", d.ID())
	}

	again, err := w.svc.EraseTenant(ctx, "acme", reason)
	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{}, again)
}

// Every deployment of the tenant is erased whatever the page size, one row
// per page or several.
func TestEraseTenant_ErasesEveryDeploymentWhateverThePageSize(t *testing.T) {
	for _, size := range []int{1, 2} {
		w := newWorld(t, size)
		var acme []*model.Deployment
		for i := range 5 {
			acme = append(acme, w.put(t, portstest.FailedAttempt("acme", uuid.New(), i, model.StatusDone)))
		}

		got, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

		require.NoError(t, err, "page size %d", size)
		assert.Equal(t, failedlogerasure.Result{FailedLogCopies: 5, FailureMessages: 5, DeploymentsErased: 5}, got, "page size %d", size)
		for _, d := range acme {
			assert.True(t, w.erased(t, d), "page size %d: deployment %s", size, d.ID())
		}
	}
}

// A tenant's failed-log erasure is refused, naming what still runs, while a worker of
// the tenant is connected or one of its deployments has not ended, and
// erases nothing.
func TestEraseTenant_RefusesWhileTheTenantStillRuns(t *testing.T) {
	t.Run("a connected worker", func(t *testing.T) {
		w := newWorld(t, 0)
		d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
		w.store.Connect(t, "acme", "edge-1", true)
		w.store.Connect(t, "acme", "edge-old", false)

		_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

		require.ErrorIs(t, err, failedlogerasure.ErrStillRunning)
		assert.Contains(t, err.Error(), "worker edge-1 is connected")
		assert.NotContains(t, err.Error(), "edge-old")
		assert.True(t, w.whole(t, d))
	})
	t.Run("an attempt that has not ended", func(t *testing.T) {
		w := newWorld(t, 0)
		d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
		taskID := uuid.New()
		w.put(t, portstest.FailedAttempt("acme", taskID, 1, model.StatusRunning))

		_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

		require.ErrorIs(t, err, failedlogerasure.ErrStillRunning)
		assert.Contains(t, err.Error(), "attempt 1 of task "+taskID.String()+" is running")
		assert.True(t, w.whole(t, d))
	})
}

// A dry run makes the same checks and counts what the call would erase,
// changing nothing and logging nothing.
func TestEraseTenant_ADryRunCountsAndChangesNothing(t *testing.T) {
	w := newWorld(t, 0)
	d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))

	got, err := w.svc.EraseTenant(asAdmin(t), "acme", failedlogerasure.Request{Reason: "ticket GDPR-12", DryRun: true})

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailedLogCopies: 1, FailureMessages: 1, DeploymentsErased: 1}, got)
	assert.True(t, w.whole(t, d))
	assert.Empty(t, w.lines(t))

	w.store.Connect(t, "acme", "edge", true)
	_, err = w.svc.EraseTenant(asAdmin(t), "acme", failedlogerasure.Request{Reason: "ticket GDPR-12", DryRun: true})
	assert.ErrorIs(t, err, failedlogerasure.ErrStillRunning)
}

// A failed-log erasure that changed something logs one line: the tenant, what was
// named, the counts, the reason and the caller's user id.
func TestEraseTenant_LogsOneLineWithTheReasonAndTheCaller(t *testing.T) {
	w := newWorld(t, 0)
	w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))

	_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)
	require.NoError(t, err)
	_, err = w.svc.EraseTenant(asAdmin(t), "acme", reason)
	require.NoError(t, err)

	lines := w.lines(t)
	require.Len(t, lines, 1, "the second call changed nothing")
	l := lines[0]
	assert.Equal(t, "acme", l["tenant_id"])
	assert.Equal(t, []any{"tenant acme"}, l["named"])
	assert.Equal(t, float64(0), l["failure_lines"])
	assert.Equal(t, float64(1), l["failed_log_copies"])
	assert.Equal(t, float64(1), l["failure_messages"])
	assert.Equal(t, "ticket GDPR-12", l["reason"])
	assert.Equal(t, "admin@ops", l["user_id"])
}

// Naming an attempt erases that attempt alone: not another attempt of its
// task, not another tenant's; an attempt this component does not hold is
// skipped.
func TestEraseAttempts_ErasesOnlyTheNamedAttempts(t *testing.T) {
	w := newWorld(t, 0)
	taskID := uuid.New()
	named := w.put(t, portstest.FailedAttempt("acme", taskID, 3, model.StatusDone))
	earlier := w.put(t, portstest.FailedAttempt("acme", taskID, 2, model.StatusDone))
	other := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 3, model.StatusDone))
	globexTask := uuid.New()
	globex := w.put(t, portstest.FailedAttempt("globex", globexTask, 0, model.StatusDone))

	got, err := w.svc.EraseAttempts(asAdmin(t), []failedlogerasure.AttemptRef{
		{TaskID: taskID.String(), Attempt: 3}, {TaskID: taskID.String(), Attempt: 3},
		{TaskID: uuid.NewString(), Attempt: 0}, {TaskID: globexTask.String(), Attempt: 0},
	}, reason)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailedLogCopies: 1, FailureMessages: 1, DeploymentsErased: 1}, got)
	assert.True(t, w.erased(t, named))
	for _, d := range []*model.Deployment{earlier, other, globex} {
		assert.True(t, w.whole(t, d), "deployment %s", d.ID())
	}
	require.Len(t, w.lines(t), 1)
	assert.Contains(t, w.lines(t)[0]["named"], taskID.String()+"/3")
}

// A named attempt that has not ended refuses the call, naming it, before
// anything is erased.
func TestEraseAttempts_RefusesAnAttemptThatHasNotEnded(t *testing.T) {
	w := newWorld(t, 0)
	done := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	runningTask := uuid.New()
	w.put(t, portstest.FailedAttempt("acme", runningTask, 0, model.StatusTerminating))

	_, err := w.svc.EraseAttempts(asAdmin(t), []failedlogerasure.AttemptRef{
		{TaskID: done.Command().TaskID, Attempt: 0}, {TaskID: runningTask.String(), Attempt: 0},
	}, reason)

	require.ErrorIs(t, err, failedlogerasure.ErrStillRunning)
	assert.Contains(t, err.Error(), "attempt 0 of task "+runningTask.String()+" is terminating")
	assert.True(t, w.whole(t, done))
}

// Naming a failure precedent erases that node's leg deployments of that
// release and nothing else.
func TestErasePrecedents_ErasesOnlyThatNodesLegsOfThatRelease(t *testing.T) {
	w := newWorld(t, 0)
	validation := w.put(t, portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone))
	seedBuild := w.put(t, portstest.FailedLeg("acme", model.ModeSeedBuild, "rel-7", "model.shop.fct_orders", model.StatusDone))
	otherNode := w.put(t, portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.dim_customers", model.StatusDone))
	otherRelease := w.put(t, portstest.FailedLeg("acme", model.ModeValidation, "rel-8", "model.shop.fct_orders", model.StatusDone))
	attempt := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))

	got, err := w.svc.ErasePrecedents(asAdmin(t), []failedlogerasure.PrecedentRef{
		{ReleaseID: "rel-7", NodeID: "model.shop.fct_orders"}, {ReleaseID: "rel-404", NodeID: "model.shop.fct_orders"},
	}, reason)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailedLogCopies: 2, FailureMessages: 2, DeploymentsErased: 2}, got)
	assert.True(t, w.erased(t, validation))
	assert.True(t, w.erased(t, seedBuild))
	for _, d := range []*model.Deployment{otherNode, otherRelease, attempt} {
		assert.True(t, w.whole(t, d), "deployment %s", d.ID())
	}
	assert.Contains(t, w.lines(t)[0]["named"], "rel-7/model.shop.fct_orders")
}

// A named precedent whose leg node has not ended refuses the call.
func TestErasePrecedents_RefusesALegNodeThatHasNotEnded(t *testing.T) {
	w := newWorld(t, 0)
	w.put(t, portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusRunning))

	_, err := w.svc.ErasePrecedents(asAdmin(t), []failedlogerasure.PrecedentRef{{ReleaseID: "rel-7", NodeID: "model.shop.fct_orders"}}, reason)

	require.ErrorIs(t, err, failedlogerasure.ErrStillRunning)
	assert.Contains(t, err.Error(), "validation of node model.shop.fct_orders of release rel-7 is running")
}

// An address that names no object is not deleted and not counted, and the
// rest of the failed-log erasure goes on: the row loses its failure text.
func TestErase_AnAddressThatNamesNoObjectIsSkipped(t *testing.T) {
	w := newWorld(t, 0)
	d := portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
	at := portstest.FailedLogErasureFixtureTime
	broken := model.ReconstituteValidation(d.ID(), nil, d.ValidationCommand(), model.StatusDone, 0, 3, at, at, &at, nil,
		"failed", "ftp://elsewhere/x.log", "", "", &at, model.AttemptFacts{LogMessage: "jane@example.com"})
	w.store.Put(t, broken)

	got, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailureMessages: 1, DeploymentsErased: 1}, got)
	held, _ := w.store.Get(d.ID())
	assert.True(t, held.FailureText().Empty())
}

// A store that fails stops the call before the row is saved, so the same
// call sent again finishes the failed-log erasure.
func TestErase_AFailedDeleteLeavesTheRowForTheNextCall(t *testing.T) {
	w := newWorld(t, 0)
	d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	w.objects.FailDelete(t, d.Facts().LogKey, errors.New("store down"))

	_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

	require.Error(t, err)
	assert.NotErrorIs(t, err, failedlogerasure.ErrInvalidRequest)
	held, _ := w.store.Get(d.ID())
	assert.False(t, held.FailureText().Empty(), "the row keeps its addresses until every object is deleted")
}

// A call that is not well formed is refused before anything is read.
func TestErase_RefusesAMalformedCall(t *testing.T) {
	w := newWorld(t, 0)
	d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	ctx := asAdmin(t)
	for name, call := range map[string]func() error{
		"no reason": func() error {
			_, err := w.svc.EraseTenant(ctx, "acme", failedlogerasure.Request{Reason: "  "})
			return err
		},
		"another tenant": func() error {
			_, err := w.svc.EraseTenant(ctx, "globex", reason)
			return err
		},
		"no tenant on the call": func() error {
			_, err := w.svc.EraseTenant(context.Background(), "", reason)
			return err
		},
		"no attempt": func() error { _, err := w.svc.EraseAttempts(ctx, nil, reason); return err },
		"a task id that is no id": func() error {
			_, err := w.svc.EraseAttempts(ctx, []failedlogerasure.AttemptRef{{TaskID: "t-42", Attempt: 3}}, reason)
			return err
		},
		"a negative attempt": func() error {
			_, err := w.svc.EraseAttempts(ctx, []failedlogerasure.AttemptRef{{TaskID: uuid.NewString(), Attempt: -1}}, reason)
			return err
		},
		"an attempt with no reason": func() error {
			_, err := w.svc.EraseAttempts(ctx, []failedlogerasure.AttemptRef{{TaskID: uuid.NewString()}}, failedlogerasure.Request{})
			return err
		},
		"no precedent": func() error { _, err := w.svc.ErasePrecedents(ctx, nil, reason); return err },
		"no release": func() error {
			_, err := w.svc.ErasePrecedents(ctx, []failedlogerasure.PrecedentRef{{NodeID: "model.shop.fct_orders"}}, reason)
			return err
		},
		"no node": func() error {
			_, err := w.svc.ErasePrecedents(ctx, []failedlogerasure.PrecedentRef{{ReleaseID: "rel-7"}}, reason)
			return err
		},
	} {
		assert.ErrorIs(t, call(), failedlogerasure.ErrInvalidRequest, name)
	}
	assert.True(t, w.whole(t, d))
}

// Attempt 0, a task's first try, is a well-formed attempt.
func TestEraseAttempts_TheFirstAttemptIsNumberZero(t *testing.T) {
	w := newWorld(t, 0)
	d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))

	got, err := w.svc.EraseAttempts(asAdmin(t), []failedlogerasure.AttemptRef{{TaskID: d.Command().TaskID, Attempt: 0}}, reason)

	require.NoError(t, err)
	assert.Equal(t, failedlogerasure.Result{FailedLogCopies: 1, FailureMessages: 1, DeploymentsErased: 1}, got)
	assert.True(t, w.erased(t, d))
}

// A failed-log erasure that stops part way still logs what it erased before it
// stopped, with the error that stopped it, so the record of a failed-log erasure is
// never lost.
func TestErase_AFailedLogErasureThatStopsPartWayLogsWhatItErased(t *testing.T) {
	w := newWorld(t, 1)
	first := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	second := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	failing := second
	if second.ID().String() < first.ID().String() {
		failing = first
	}
	w.objects.FailDelete(t, failing.Facts().LogKey, errors.New("store down"))

	_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

	require.Error(t, err)
	lines := w.lines(t)
	require.Len(t, lines, 1, "the part already erased is logged")
	assert.Equal(t, float64(1), lines[0]["failed_log_copies"])
	assert.Contains(t, lines[0]["stopped_by"], "store down")
}

// pageFailingStore is the fake store whose read of a tenant's page fails
// from its second read on, as a database that stops answering part way.
type pageFailingStore struct {
	*fakes.FakeFailedLogErasureStore
	reads int
}

func (s *pageFailingStore) PageOfTenant(ctx context.Context, tenantID string, after uuid.UUID, limit int) ([]*model.Deployment, error) {
	s.reads++
	if s.reads > 1 {
		return nil, errors.New("database down")
	}
	return s.FakeFailedLogErasureStore.PageOfTenant(ctx, tenantID, after, limit)
}

// A tenant's failed-log erasure that stops on a failed read after a first
// page is logged with what that page erased and the error.
func TestEraseTenant_AFailedReadPartWayIsLogged(t *testing.T) {
	w := newWorld(t, 1)
	w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	w.svc = failedlogerasure.New(failedlogerasure.Deps{
		Store: &pageFailingStore{FakeFailedLogErasureStore: w.store}, Objects: w.objects,
		Logger: slog.New(slog.NewJSONHandler(w.logs, nil)), PageSize: 1,
	})

	_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

	require.Error(t, err)
	lines := w.lines(t)
	require.Len(t, lines, 1)
	assert.Equal(t, float64(1), lines[0]["failed_log_copies"])
	assert.Contains(t, lines[0]["stopped_by"], "database down")
}

// A dry run counts only the failed-log copies the call would delete: an
// address that names no object counts in neither.
func TestEraseTenant_ADryRunCountsTheCopiesTheCallDeletes(t *testing.T) {
	w := newWorld(t, 0)
	d := portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
	at := portstest.FailedLogErasureFixtureTime
	broken := model.ReconstituteValidation(d.ID(), nil, d.ValidationCommand(), model.StatusDone, 0, 3, at, at, &at, nil,
		"failed", "ftp://elsewhere/x.log", "", "", &at, model.AttemptFacts{LogMessage: "jane@example.com"})
	w.store.Put(t, broken)

	dry, err := w.svc.EraseTenant(asAdmin(t), "acme", failedlogerasure.Request{Reason: "ticket GDPR-12", DryRun: true})
	require.NoError(t, err)
	real, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)
	require.NoError(t, err)

	assert.Equal(t, real, dry)
}

// A deployment that held only a result block address is still a deployment
// the call changed, so the call logs its line.
func TestEraseTenant_ADeploymentWithOnlyAResultBlockIsLogged(t *testing.T) {
	w := newWorld(t, 0)
	d := portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
	at := portstest.FailedLogErasureFixtureTime
	onlyResults := model.ReconstituteValidation(d.ID(), nil, d.ValidationCommand(), model.StatusDone, 0, 3, at, at, &at, nil,
		"failed", "", "run-results/task-executions/shop/public/orders/x.json", "", &at, model.AttemptFacts{})
	w.put(t, onlyResults)

	_, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

	require.NoError(t, err)
	held, _ := w.store.Get(d.ID())
	require.True(t, held.FailureText().Empty())
	require.Len(t, w.lines(t), 1, "the erasure changed a deployment")
	assert.Equal(t, float64(1), w.lines(t)[0]["deployments_erased"])
}

// A call stopped after it deleted a deployment's failed-log copy reports
// that copy, though the deployment's row was not saved.
func TestEraseTenant_AStoppedCallReportsTheCopiesItDeleted(t *testing.T) {
	w := newWorld(t, 0)
	d := w.put(t, portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone))
	w.objects.FailDelete(t, d.Facts().RunResultsKey, errors.New("store down"))

	got, err := w.svc.EraseTenant(asAdmin(t), "acme", reason)

	require.Error(t, err)
	assert.Equal(t, int64(1), got.FailedLogCopies, "the log was deleted before the call stopped")
	assert.Zero(t, got.FailureMessages, "the row was not saved")
	require.Len(t, w.lines(t), 1)
	assert.Equal(t, float64(1), w.lines(t)[0]["failed_log_copies"])
}
