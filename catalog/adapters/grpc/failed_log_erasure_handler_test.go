package grpc_test

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	grpcadapter "github.com/carolsimone/continuo/catalog/adapters/grpc"
	catalogv1 "github.com/carolsimone/continuo/catalog/api/catalog/v1"
	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure/failedlogerasuretest"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var failedLogErasureOrders = casebase.PrecedentRef{ReleaseID: "rel-1", NodeID: "analytics.orders"}

// newFailedLogErasureHandler returns a FailedLogErasureHandler on the real failed-log erasure service
// over a Memory holding tenant's orders failure precedent with a failure line,
// with the service's log lines in the returned buffer.
func newFailedLogErasureHandler(t *testing.T, tenant string) (*grpcadapter.FailedLogErasureHandler, *failedlogerasuretest.Memory, *bytes.Buffer) {
	t.Helper()
	store := failedlogerasuretest.NewMemory()
	store.Plant(t, tenant, casebase.FailurePrecedent{
		ReleaseID: failedLogErasureOrders.ReleaseID, NodeID: failedLogErasureOrders.NodeID,
		Signature: "sig", ErrorExcerpt: "null value in column email", DBTLogURI: "s3://l/orders.log",
	})
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	svc := failedlogerasure.NewService(store, func() time.Time { return time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC) }, logger)
	return grpcadapter.NewFailedLogErasureHandler(svc, logger), store, logs
}

func TestFailedLogErasureHandlerRefusesInvalidArguments(t *testing.T) {
	ctx := identity.WithTenant(context.Background(), "acme")
	cases := map[string]func(h *grpcadapter.FailedLogErasureHandler) error{
		"EraseTenant with an empty reason": func(h *grpcadapter.FailedLogErasureHandler) error {
			_, err := h.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: "acme"})
			return err
		},
		"EraseTenant naming another tenant": func(h *grpcadapter.FailedLogErasureHandler) error {
			_, err := h.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: "globex", Reason: "ER-12"})
			return err
		},
		"ErasePrecedents with an empty reason": func(h *grpcadapter.FailedLogErasureHandler) error {
			_, err := h.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{
				Precedents: []*catalogv1.PrecedentRef{{ReleaseId: "rel-1", NodeId: "analytics.orders"}},
			})
			return err
		},
		"ErasePrecedents naming none": func(h *grpcadapter.FailedLogErasureHandler) error {
			_, err := h.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{Reason: "ER-12"})
			return err
		},
		"ErasePrecedents with a malformed ref": func(h *grpcadapter.FailedLogErasureHandler) error {
			_, err := h.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{
				Reason:     "ER-12",
				Precedents: []*catalogv1.PrecedentRef{{ReleaseId: "rel-1", NodeId: "analytics.orders"}, {ReleaseId: "rel-1"}},
			})
			return err
		},
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			h, store, _ := newFailedLogErasureHandler(t, "acme")
			err := call(h)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "got %v", err)
			p, _ := store.Find(t, "acme", failedLogErasureOrders)
			assert.NotEmpty(t, p.ErrorExcerpt, "nothing is erased")
		})
	}
}

func TestFailedLogErasureHandlerRefusesWhileABackupHoldsTheLease(t *testing.T) {
	h, store, _ := newFailedLogErasureHandler(t, "acme")
	store.HoldBackupLease(t, "acme")
	ctx := identity.WithTenant(context.Background(), "acme")

	_, err := h.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: "acme", Reason: "ER-12"})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "got %v", err)
	_, err = h.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{
		Reason: "ER-12", Precedents: []*catalogv1.PrecedentRef{{ReleaseId: "rel-1", NodeId: "analytics.orders"}},
	})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "got %v", err)
}

func TestFailedLogErasureHandlerRefusesARequestWithNoTenant(t *testing.T) {
	h, _, _ := newFailedLogErasureHandler(t, "acme")
	_, err := h.EraseTenant(context.Background(), &catalogv1.EraseTenantRequest{TenantId: "acme", Reason: "ER-12"})
	assert.Equal(t, codes.Internal, status.Code(err))
}

// TestServer_ServesFailedLogErasure calls the failed-log erasure through the gRPC server,
// its interceptors included: the call erases the default tenant's failure
// precedent, answers its count (and zero on a second call), and logs the
// caller's user id from the request's metadata.
func TestServer_ServesFailedLogErasure(t *testing.T) {
	tenant := pkgevents.DefaultTenantID
	handler, store, logs := newFailedLogErasureHandler(t, tenant)
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	query := grpcadapter.NewQueryHandler(stubNodeReader{&tenantLog{}}, stubCodeVersionHistoryReader{&tenantLog{}}, stubPrecedentHistoryReader{&tenantLog{}}, stubContractHistoryReader{&tenantLog{}}, logger)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpcadapter.NewServer(lis, query, handler, logger)
	go func() { _ = server.Start() }()
	t.Cleanup(func() { _ = server.Shutdown(context.Background()) })
	conn, err := grpc.NewClient(server.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := catalogv1.NewFailedLogErasureClient(conn)
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), identity.MetadataKey, "admin-1"), 10*time.Second)
	defer cancel()

	dry, err := client.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{
		Reason: "ER-12", DryRun: true,
		Precedents: []*catalogv1.PrecedentRef{{ReleaseId: "rel-1", NodeId: "analytics.orders"}},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, dry.GetFailureLines())
	p, _ := store.Find(t, tenant, failedLogErasureOrders)
	assert.NotEmpty(t, p.ErrorExcerpt, "a dry run erases nothing")

	got, err := client.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: tenant, Reason: "ER-12"})
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.GetFailureLines())
	assert.Zero(t, got.GetFailedLogCopies())
	assert.Zero(t, got.GetFailureMessages())
	p, _ = store.Find(t, tenant, failedLogErasureOrders)
	assert.Empty(t, p.ErrorExcerpt)
	assert.False(t, p.ErasedAt.IsZero())

	again, err := client.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: tenant, Reason: "ER-12"})
	require.NoError(t, err)
	assert.Zero(t, again.GetFailureLines())

	assert.Contains(t, logs.String(), `"user_id":"admin-1"`)
	assert.Equal(t, 1, bytes.Count(logs.Bytes(), []byte(`"msg":"failed-log erasure"`)), "one line for the one failed-log erasure that changed something")
}

func TestPrecedentToProtoMarksAnErasedPrecedent(t *testing.T) {
	erasedAt := time.Date(2026, 12, 16, 9, 30, 0, 0, time.UTC)
	pr := &fakePrecedentHistoryReader{precedents: []casebase.Precedent{
		{Failure: casebase.FailurePrecedent{ReleaseID: "rel-1", NodeID: "analytics.orders", ErasedAt: erasedAt}},
		{Failure: casebase.FailurePrecedent{ReleaseID: "rel-2", NodeID: "analytics.orders", ErrorExcerpt: "boom"}},
	}}
	h := newHandlerWithPrecedents(pr)
	resp, err := h.GetPrecedents(identity.WithTenant(context.Background(), "acme"), &catalogv1.GetPrecedentsRequest{Signature: "sig"})
	require.NoError(t, err)
	require.Len(t, resp.GetPrecedents(), 2)
	assert.Equal(t, "2026-12-16T09:30:00Z", resp.GetPrecedents()[0].GetErasedAt())
	assert.Empty(t, resp.GetPrecedents()[0].GetErrorExcerpt())
	assert.Empty(t, resp.GetPrecedents()[1].GetErasedAt(), "a precedent never erased has no erased_at")
	assert.Equal(t, "boom", resp.GetPrecedents()[1].GetErrorExcerpt())
}
