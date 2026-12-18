package internalgrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

// failedLogErasurePort serves the internal port with failed-log erasure over a fake
// store and an object store in memory, and a client of it that calls as the
// admin "admin@ops".
type failedLogErasurePort struct {
	store   *fakes.FakeFailedLogErasureStore
	objects *objectstoretest.Memory
	client  executionv1.FailedLogErasureClient
}

func serveFailedLogErasure(t *testing.T, opts ...internalgrpc.Option) executionv1.FailedLogErasureClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, statuses{}, slog.New(slog.NewTextHandler(io.Discard, nil)), opts...)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return executionv1.NewFailedLogErasureClient(conn)
}

func newFailedLogErasurePort(t *testing.T) *failedLogErasurePort {
	t.Helper()
	p := &failedLogErasurePort{store: fakes.NewFakeFailedLogErasureStore(), objects: objectstoretest.NewMemory("continuo")}
	svc := failedlogerasure.New(failedlogerasure.Deps{Store: p.store, Objects: s3adapter.NewFailedLogObjects(p.objects),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	p.client = serveFailedLogErasure(t, internalgrpc.WithFailedLogErasure(svc))
	return p
}

func asAdminCall() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), identity.MetadataKey, "admin@ops")
}

// The tenant of every call on this port is the one the identity interceptor
// gives it.
const tenant = events.DefaultTenantID

// A tenant's failed-log erasure answers what it erased, and a second call zero counts.
func TestEraseTenant_AnswersWhatItErased(t *testing.T) {
	p := newFailedLogErasurePort(t)
	p.store.Put(t, portstest.FailedAttempt(tenant, uuid.New(), 0, model.StatusDone))

	got, err := p.client.EraseTenant(asAdminCall(), &executionv1.EraseTenantRequest{TenantId: tenant, Reason: "GDPR-12"})

	require.NoError(t, err)
	assert.Equal(t, int64(1), got.GetFailedLogCopies())
	assert.Equal(t, int64(1), got.GetFailureMessages())
	assert.Zero(t, got.GetFailureLines())
	again, err := p.client.EraseTenant(asAdminCall(), &executionv1.EraseTenantRequest{TenantId: tenant, Reason: "GDPR-12"})
	require.NoError(t, err)
	assert.Zero(t, again.GetFailedLogCopies())
	assert.Zero(t, again.GetFailureMessages())
}

// A call that is not well formed is INVALID_ARGUMENT.
func TestFailedLogErasure_AMalformedCallIsInvalidArgument(t *testing.T) {
	p := newFailedLogErasurePort(t)
	ctx := asAdminCall()
	for name, call := range map[string]func() error{
		"no reason": func() error {
			_, err := p.client.EraseTenant(ctx, &executionv1.EraseTenantRequest{TenantId: tenant})
			return err
		},
		"another tenant": func() error {
			_, err := p.client.EraseTenant(ctx, &executionv1.EraseTenantRequest{TenantId: "acme", Reason: "GDPR-12"})
			return err
		},
		"no attempt": func() error {
			_, err := p.client.EraseAttempts(ctx, &executionv1.EraseAttemptsRequest{Reason: "GDPR-12"})
			return err
		},
		"an empty task id": func() error {
			_, err := p.client.EraseAttempts(ctx, &executionv1.EraseAttemptsRequest{Reason: "GDPR-12",
				Attempts: []*executionv1.AttemptRef{{Attempt: 1}}})
			return err
		},
		"a negative attempt": func() error {
			_, err := p.client.EraseAttempts(ctx, &executionv1.EraseAttemptsRequest{Reason: "GDPR-12",
				Attempts: []*executionv1.AttemptRef{{TaskId: uuid.NewString(), Attempt: -1}}})
			return err
		},
		"no precedent": func() error {
			_, err := p.client.ErasePrecedents(ctx, &executionv1.ErasePrecedentsRequest{Reason: "GDPR-12"})
			return err
		},
		"an empty node": func() error {
			_, err := p.client.ErasePrecedents(ctx, &executionv1.ErasePrecedentsRequest{Reason: "GDPR-12",
				Precedents: []*executionv1.PrecedentRef{{ReleaseId: "rel-7"}}})
			return err
		},
	} {
		assert.Equal(t, codes.InvalidArgument, status.Code(call()), name)
	}
}

// A failed-log erasure refused while work still runs is FAILED_PRECONDITION and names
// what runs.
func TestFailedLogErasure_WorkThatStillRunsIsFailedPrecondition(t *testing.T) {
	p := newFailedLogErasurePort(t)
	p.store.Connect(t, tenant, "edge-1", true)
	taskID := uuid.New()
	p.store.Put(t, portstest.FailedAttempt(tenant, taskID, 0, model.StatusRunning))
	p.store.Put(t, portstest.FailedLeg(tenant, model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusRunning))

	_, err := p.client.EraseTenant(asAdminCall(), &executionv1.EraseTenantRequest{TenantId: tenant, Reason: "GDPR-12"})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "worker edge-1 is connected")

	_, err = p.client.EraseAttempts(asAdminCall(), &executionv1.EraseAttemptsRequest{Reason: "GDPR-12",
		Attempts: []*executionv1.AttemptRef{{TaskId: taskID.String(), Attempt: 0}}})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "attempt 0 of task "+taskID.String())

	_, err = p.client.ErasePrecedents(asAdminCall(), &executionv1.ErasePrecedentsRequest{Reason: "GDPR-12",
		Precedents: []*executionv1.PrecedentRef{{ReleaseId: "rel-7", NodeId: "model.shop.fct_orders"}}})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
}

// Named attempts and precedents are erased, and a dry run answers the same
// counts while erasing nothing.
func TestFailedLogErasure_ErasesNamedAttemptsAndPrecedents(t *testing.T) {
	p := newFailedLogErasurePort(t)
	attempt := portstest.FailedAttempt(tenant, uuid.New(), 2, model.StatusDone)
	leg := portstest.FailedLeg(tenant, model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
	p.store.Put(t, attempt)
	p.store.Put(t, leg)
	attempts := &executionv1.EraseAttemptsRequest{Reason: "GDPR-12", DryRun: true,
		Attempts: []*executionv1.AttemptRef{{TaskId: attempt.Command().TaskID, Attempt: 2}}}

	dry, err := p.client.EraseAttempts(asAdminCall(), attempts)
	require.NoError(t, err)
	assert.Equal(t, int64(1), dry.GetFailureMessages())
	held, _ := p.store.Get(attempt.ID())
	assert.False(t, held.FailureText().Empty(), "a dry run erases nothing")

	attempts.DryRun = false
	got, err := p.client.EraseAttempts(asAdminCall(), attempts)
	require.NoError(t, err)
	assert.Equal(t, int64(1), got.GetFailedLogCopies())
	held, _ = p.store.Get(attempt.ID())
	assert.True(t, held.FailureText().Empty())

	got, err = p.client.ErasePrecedents(asAdminCall(), &executionv1.ErasePrecedentsRequest{Reason: "GDPR-12",
		Precedents: []*executionv1.PrecedentRef{{ReleaseId: "rel-7", NodeId: "model.shop.fct_orders"}}})
	require.NoError(t, err)
	assert.Equal(t, int64(1), got.GetFailureMessages())
	held, _ = p.store.Get(leg.ID())
	assert.True(t, held.FailureText().Empty())
}

// A failure of the component itself is INTERNAL, and the same call sent
// again finishes the failed-log erasure.
func TestFailedLogErasure_AStoreThatFailsIsInternal(t *testing.T) {
	p := newFailedLogErasurePort(t)
	d := portstest.FailedAttempt(tenant, uuid.New(), 0, model.StatusDone)
	p.store.Put(t, d)
	p.objects.FailDelete(objectstore.Ref{Bucket: "continuo", Key: d.Facts().LogKey}, errors.New("store down"))

	_, err := p.client.EraseTenant(asAdminCall(), &executionv1.EraseTenantRequest{TenantId: tenant, Reason: "GDPR-12"})

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.NotContains(t, status.Convert(err).Message(), "store down", "the cause stays in the component's log")
}

// A port built without failed-log erasure answers UNIMPLEMENTED.
func TestFailedLogErasure_UnimplementedWithoutTheService(t *testing.T) {
	client := serveFailedLogErasure(t)

	_, err := client.EraseTenant(asAdminCall(), &executionv1.EraseTenantRequest{TenantId: tenant, Reason: "GDPR-12"})

	assert.Equal(t, codes.Unimplemented, status.Code(err))
}
