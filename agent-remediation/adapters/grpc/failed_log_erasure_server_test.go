package grpc_test

import (
	"bytes"
	"context"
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
	"google.golang.org/grpc/test/bufconn"

	grpcadapter "github.com/carolsimone/continuo/agent-remediation/adapters/grpc"
	"github.com/carolsimone/continuo/agent-remediation/adapters/memory"
	remediationv1 "github.com/carolsimone/continuo/agent-remediation/api/remediation/v1"
	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/service/failedlogerasure"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
)

// failedLogErasureClient serves the FailedLogErasure server, with the failed-log erasure service
// over an in-memory store, behind the identity interceptor main.go installs,
// and returns a client of it with the store and the server's log.
func failedLogErasureClient(t *testing.T) (remediationv1.FailedLogErasureClient, *memory.Store, *bytes.Buffer) {
	t.Helper()
	store := memory.NewStore()
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	svc := failedlogerasure.New(failedlogerasure.Deps{
		NewUoW:       func() uow.UnitOfWork { return memory.NewUnitOfWork(store) },
		Remediations: store.RemediationRepository(),
		Logger:       logger,
	})
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(identity.UnaryServerInterceptor()))
	remediationv1.RegisterFailedLogErasureServer(srv, grpcadapter.NewFailedLogErasureServer(svc, logger))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return remediationv1.NewFailedLogErasureClient(conn), store, logs
}

func callCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, identity.MetadataKey, "u-admin")
}

func TestEraseTenant_RefusesArgumentsThatNameNothingValid(t *testing.T) {
	client, _, _ := failedLogErasureClient(t)
	for name, req := range map[string]*remediationv1.EraseTenantRequest{
		"empty reason":   {TenantId: "default"},
		"another tenant": {TenantId: "globex", Reason: "ticket 42"},
		"no tenant":      {Reason: "ticket 42"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := client.EraseTenant(callCtx(t), req)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		})
	}
}

func TestErasePrecedents_RefusesArgumentsThatNameNothingValid(t *testing.T) {
	client, _, _ := failedLogErasureClient(t)
	for name, req := range map[string]*remediationv1.ErasePrecedentsRequest{
		"empty reason": {Precedents: []*remediationv1.PrecedentRef{{ReleaseId: "rel-7", NodeId: "model.p.orders"}}},
		"no precedent": {Reason: "ticket 42"},
		"no release":   {Reason: "ticket 42", Precedents: []*remediationv1.PrecedentRef{{NodeId: "model.p.orders"}}},
		"no node":      {Reason: "ticket 42", Precedents: []*remediationv1.PrecedentRef{{ReleaseId: "rel-7"}}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := client.ErasePrecedents(callCtx(t), req)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		})
	}
}

func TestEraseTenant_IsFailedPreconditionWhileARoundRunsNamingIt(t *testing.T) {
	client, store, _ := failedLogErasureClient(t)
	_, err := store.RemediationRepository().Create(context.Background(), remediation.Remediation{
		ID: uuid.New(), TenantID: "default", ReleaseID: "rel-8", Round: 2, Flow: "rejected-release",
		Status: remediation.StatusRunning, TriggerPayload: []byte(`{}`), TriggerMessageID: "1-0",
	})
	require.NoError(t, err)

	_, err = client.EraseTenant(callCtx(t), &remediationv1.EraseTenantRequest{TenantId: "default", Reason: "ticket 42", DryRun: true})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "round 2 of release rel-8")

	_, err = client.ErasePrecedents(callCtx(t), &remediationv1.ErasePrecedentsRequest{
		Reason: "ticket 42", Precedents: []*remediationv1.PrecedentRef{{ReleaseId: "rel-8", NodeId: "model.p.orders"}},
	})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestEraseTenant_AnswersTheCountsAndLogsTheCallersUserID(t *testing.T) {
	client, store, logs := failedLogErasureClient(t)
	require.NoError(t, store.FixRepository().Upsert(context.Background(), fix.Fix{
		Source: "validation", ReleaseID: "rel-7", Round: 1, Try: 1, NodeID: "model.p.orders", Status: fix.StatusFailed,
		NodeOutcomes: map[string]fix.NodeOutcome{
			"model.p.orders": {Status: fix.StatusFailed, Reason: "ann@acme.com is not unique", Code: model.HandoverReasonDraftsSpent},
		},
	}))

	dry, err := client.EraseTenant(callCtx(t), &remediationv1.EraseTenantRequest{TenantId: "default", Reason: "ticket 42", DryRun: true})
	require.NoError(t, err)
	assert.Equal(t, int64(1), dry.FailureLines)
	assert.Empty(t, logs.String(), "a dry run logs nothing")

	got, err := client.EraseTenant(callCtx(t), &remediationv1.EraseTenantRequest{TenantId: "default", Reason: "ticket 42"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), got.FailureLines)
	assert.Zero(t, got.FailureMessages)
	assert.Zero(t, got.FailedLogCopies)
	assert.Contains(t, logs.String(), `"user_id":"u-admin"`)
	assert.Empty(t, store.Fixes()[0].Fix.NodeOutcomes["model.p.orders"].Reason)

	again, err := client.EraseTenant(callCtx(t), &remediationv1.EraseTenantRequest{TenantId: "default", Reason: "ticket 42"})
	require.NoError(t, err)
	assert.Zero(t, again.FailureLines, "a second call erases nothing more")
}

func TestFailedLogErasureServer_RefusesAContextWithNoTenant(t *testing.T) {
	srv := grpcadapter.NewFailedLogErasureServer(nil, nil)

	_, err := srv.EraseTenant(context.Background(), &remediationv1.EraseTenantRequest{TenantId: "default", Reason: "ticket 42"})
	assert.Equal(t, codes.Internal, status.Code(err))
	_, err = srv.ErasePrecedents(context.Background(), &remediationv1.ErasePrecedentsRequest{Reason: "ticket 42"})
	assert.Equal(t, codes.Internal, status.Code(err))
}
