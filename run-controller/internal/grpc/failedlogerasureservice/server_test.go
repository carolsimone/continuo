package failedlogerasureservice_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	"github.com/carolsimone/continuo/run-controller/internal/grpc/failedlogerasureservice"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/carolsimone/continuo/run-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// tenant is the tenant the identity interceptor resolves for every request.
const tenant = pkgevents.DefaultTenantID

// edge is the FailedLogErasure server over the real failed-log erasure service, the
// fake unit of work and the fake failure texts.
type edge struct {
	server *failedlogerasureservice.Server
	texts  *uow.FakeFailureTexts
	logs   *bytes.Buffer
}

func newEdge() *edge {
	unit := &uow.FakeUnitOfWork{}
	texts := uow.NewFakeFailureTexts(unit.InTransaction)
	unit.FailureTextRepo = texts
	logs := &bytes.Buffer{}
	svc := failedlogerasure.New(func() uow.UnitOfWork { return unit }, failedlogerasure.DefaultBatchSize,
		slog.New(slog.NewJSONHandler(logs, nil)))
	return &edge{server: failedlogerasureservice.NewServer(svc, slog.New(slog.NewTextHandler(io.Discard, nil))), texts: texts, logs: logs}
}

// call runs handler as the gRPC server runs it: behind the identity
// interceptor, for a request that carries the user id userID.
func call[Req, Resp any](t *testing.T, userID string, req Req, handler func(context.Context, Req) (Resp, error)) (Resp, error) {
	t.Helper()
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(identity.MetadataKey, userID))
	out, err := identity.UnaryServerInterceptor()(ctx, req, nil, func(ctx context.Context, req any) (any, error) {
		return handler(ctx, req.(Req))
	})
	if err != nil {
		var zero Resp
		return zero, err
	}
	return out.(Resp), nil
}

// failed stores a failed attempt of the tenant holding failure text, in a
// run of runStatus, and returns it.
func (e *edge) failed(runStatus run.RunStatus, ref failuretext.AttemptRef) failuretext.AttemptRef {
	runID := uuid.New()
	e.texts.PutRun(tenant, runID, runStatus, time.Now())
	e.texts.PutAttempt(uow.StoredAttemptText{
		TenantID: tenant, RunID: runID, Ref: ref, Status: run.AttemptFailed, Message: "boom for bob@example.com",
	})
	return ref
}

func (e *edge) holds(ref failuretext.AttemptRef) bool {
	a, _ := e.texts.Attempt(tenant, ref)
	return a.Message != ""
}

func requireStatus(t *testing.T, err error, code codes.Code, msg string) {
	t.Helper()
	require.Equal(t, code, status.Code(err), "%v", err)
	assert.Contains(t, status.Convert(err).Message(), msg)
}

func TestEraseTenant_ErasesTheCallersTenantAndAnswersTheCounts(t *testing.T) {
	e := newEdge()
	ref := e.failed(run.RunStatusFailed, failuretext.AttemptRef{TaskID: uuid.New()})

	res, err := call(t, "issuer|alice", &runv1.EraseTenantRequest{TenantId: tenant, Reason: "ticket 7"}, e.server.EraseTenant)

	require.NoError(t, err)
	assert.True(t, proto.Equal(&runv1.FailedLogErasureResult{FailureMessages: 1}, res), "got %v", res)
	assert.False(t, e.holds(ref))
	assert.Contains(t, e.logs.String(), `"user_id":"issuer|alice"`, "the log line names the caller")
}

func TestEraseTenant_RefusesATenantThatIsNotTheCallers(t *testing.T) {
	for _, named := range []string{"", "acme"} {
		e := newEdge()
		ref := e.failed(run.RunStatusFailed, failuretext.AttemptRef{TaskID: uuid.New()})

		_, err := call(t, "issuer|alice", &runv1.EraseTenantRequest{TenantId: named, Reason: "ticket 7"}, e.server.EraseTenant)

		requireStatus(t, err, codes.InvalidArgument, "is not the caller's tenant")
		assert.True(t, e.holds(ref))
	}
}

func TestEraseTenant_RefusesAnEmptyReason(t *testing.T) {
	e := newEdge()

	_, err := call(t, "issuer|alice", &runv1.EraseTenantRequest{TenantId: tenant}, e.server.EraseTenant)

	requireStatus(t, err, codes.InvalidArgument, "reason is required")
}

func TestEraseTenant_IsAFailedPreconditionNamingTheRunThatHasNotEnded(t *testing.T) {
	e := newEdge()
	ref := e.failed(run.RunStatusFailed, failuretext.AttemptRef{TaskID: uuid.New()})
	open := uuid.New()
	e.texts.PutRun(tenant, open, run.RunStatusRunning, time.Now())

	_, err := call(t, "issuer|alice", &runv1.EraseTenantRequest{TenantId: tenant, Reason: "ticket 7"}, e.server.EraseTenant)

	requireStatus(t, err, codes.FailedPrecondition, open.String())
	assert.True(t, e.holds(ref))
}

func TestEraseTenant_RefusesARequestWithNoTenant(t *testing.T) {
	e := newEdge()

	_, err := e.server.EraseTenant(context.Background(), &runv1.EraseTenantRequest{TenantId: tenant, Reason: "ticket 7"})

	requireStatus(t, err, codes.Internal, "the request carries no tenant")
}

func TestEraseTenant_AFailureOfTheStoreIsInternal(t *testing.T) {
	e := newEdge()
	e.texts.FailWith = errors.New("connection reset")

	_, err := call(t, "issuer|alice", &runv1.EraseTenantRequest{TenantId: tenant, Reason: "ticket 7"}, e.server.EraseTenant)

	requireStatus(t, err, codes.Internal, "EraseTenant")
}

func TestEraseTenant_DryRunAnswersTheCountsAndChangesNothing(t *testing.T) {
	e := newEdge()
	ref := e.failed(run.RunStatusFailed, failuretext.AttemptRef{TaskID: uuid.New()})

	res, err := call(t, "issuer|alice", &runv1.EraseTenantRequest{TenantId: tenant, Reason: "ticket 7", DryRun: true}, e.server.EraseTenant)

	require.NoError(t, err)
	assert.Equal(t, int64(1), res.GetFailureMessages())
	assert.True(t, e.holds(ref))
}

func TestEraseAttempts_ErasesTheNamedAttemptCountedFromZero(t *testing.T) {
	e := newEdge()
	task := uuid.New()
	first := e.failed(run.RunStatusFailed, failuretext.AttemptRef{TaskID: task, Attempt: 0})
	retry := e.failed(run.RunStatusFailed, failuretext.AttemptRef{TaskID: task, Attempt: 1})

	res, err := call(t, "issuer|alice", &runv1.EraseAttemptsRequest{
		Attempts: []*runv1.AttemptRef{{TaskId: task.String(), Attempt: 0}}, Reason: "ticket 7",
	}, e.server.EraseAttempts)

	require.NoError(t, err)
	assert.True(t, proto.Equal(&runv1.FailedLogErasureResult{FailureMessages: 1}, res), "got %v", res)
	assert.False(t, e.holds(first))
	assert.True(t, e.holds(retry))
}

func TestEraseAttempts_RefusesAMalformedRequest(t *testing.T) {
	task := uuid.NewString()
	cases := map[string]struct {
		req *runv1.EraseAttemptsRequest
		msg string
	}{
		"no attempt": {&runv1.EraseAttemptsRequest{Reason: "r"}, "at least one attempt"},
		"task id that is not a uuid": {&runv1.EraseAttemptsRequest{Reason: "r", Attempts: []*runv1.AttemptRef{
			{TaskId: task}, {TaskId: "t-42", Attempt: 3},
		}}, `attempts[1]: task_id "t-42" is not a task id`},
		"empty task id": {&runv1.EraseAttemptsRequest{Reason: "r", Attempts: []*runv1.AttemptRef{{Attempt: 3}}}, `attempts[0]: task_id "" is not a task id`},
		"negative attempt": {&runv1.EraseAttemptsRequest{Reason: "r", Attempts: []*runv1.AttemptRef{
			{TaskId: task, Attempt: -1},
		}}, "attempt -1 is negative"},
		"no reason": {&runv1.EraseAttemptsRequest{Attempts: []*runv1.AttemptRef{{TaskId: task}}}, "reason is required"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := call(t, "issuer|alice", c.req, newEdge().server.EraseAttempts)

			requireStatus(t, err, codes.InvalidArgument, c.msg)
		})
	}
}

func TestEraseAttempts_IsAFailedPreconditionNamingTheAttemptThatHasNotEnded(t *testing.T) {
	e := newEdge()
	task := uuid.New()
	runID := uuid.New()
	e.texts.PutRun(tenant, runID, run.RunStatusRunning, time.Now())
	e.texts.PutAttempt(uow.StoredAttemptText{TenantID: tenant, RunID: runID, Ref: failuretext.AttemptRef{TaskID: task, Attempt: 2}, Status: run.AttemptQueued})

	_, err := call(t, "issuer|alice", &runv1.EraseAttemptsRequest{
		Attempts: []*runv1.AttemptRef{{TaskId: task.String(), Attempt: 2}}, Reason: "ticket 7",
	}, e.server.EraseAttempts)

	requireStatus(t, err, codes.FailedPrecondition, task.String()+"/2 (queued)")
}

func TestEraseAttempts_AnAttemptItDoesNotHoldIsSkipped(t *testing.T) {
	e := newEdge()

	res, err := call(t, "issuer|alice", &runv1.EraseAttemptsRequest{
		Attempts: []*runv1.AttemptRef{{TaskId: uuid.NewString(), Attempt: 0}}, Reason: "ticket 7",
	}, e.server.EraseAttempts)

	require.NoError(t, err)
	assert.Zero(t, res.GetFailureMessages())
}
