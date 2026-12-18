package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	releasev1 "github.com/carolsimone/continuo/release-controller/api/release/v1"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// startFailedLogErasureServer serves the fake checks on a free port and returns a
// FailedLogErasure client of it.
func startFailedLogErasureServer(t *testing.T, repo fakeReleaseCheckRepo) releasev1.FailedLogErasureClient {
	t.Helper()
	deps := &handlers.Deps{NewUoW: func() uow.UnitOfWork { return fakeUoW{checks: repo} }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	srvLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := NewServer(srvLis, deps, deps.Logger)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	// The client dials the loopback address and waits for the server to be
	// ready, so a call made while Start is still beginning to serve is not
	// failed as UNAVAILABLE.
	_, port, err := net.SplitHostPort(srv.Addr())
	require.NoError(t, err)
	conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", port),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return releasev1.NewFailedLogErasureClient(conn)
}

func TestEraseTenant_ArgumentErrors(t *testing.T) {
	c := startFailedLogErasureServer(t, fakeReleaseCheckRepo{})
	ctx := context.Background()

	for name, req := range map[string]*releasev1.EraseTenantRequest{
		"no reason":                      {TenantId: "default"},
		"a blank reason":                 {TenantId: "default", Reason: "  "},
		"another tenant than the caller": {TenantId: "globex", Reason: "ticket-42"},
		"no tenant":                      {Reason: "ticket-42"},
	} {
		_, err := c.EraseTenant(ctx, req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
	}
}

func TestErasePrecedents_ArgumentErrors(t *testing.T) {
	c := startFailedLogErasureServer(t, fakeReleaseCheckRepo{})
	ctx := context.Background()
	ref := &releasev1.PrecedentRef{ReleaseId: "rel-7", NodeId: "model.core.fct_orders"}

	for name, req := range map[string]*releasev1.ErasePrecedentsRequest{
		"no precedent":  {Reason: "ticket-42"},
		"no reason":     {Precedents: []*releasev1.PrecedentRef{ref}},
		"no release id": {Precedents: []*releasev1.PrecedentRef{ref, {NodeId: "model.core.a"}}, Reason: "ticket-42"},
		"no node id":    {Precedents: []*releasev1.PrecedentRef{{ReleaseId: "rel-7"}}, Reason: "ticket-42"},
	} {
		_, err := c.ErasePrecedents(ctx, req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
	}
}

// A failure to read the checks is the server's failure, and the same call may
// be sent again.
func TestErasePrecedents_AFailedReadIsInternal(t *testing.T) {
	c := startFailedLogErasureServer(t, fakeReleaseCheckRepo{checks: map[string]*releasecheck.Check{}, errID: "rel-broken"})

	_, err := c.ErasePrecedents(context.Background(), &releasev1.ErasePrecedentsRequest{
		Precedents: []*releasev1.PrecedentRef{{ReleaseId: "rel-broken", NodeId: "model.core.a"}}, Reason: "ticket-42",
	})

	assert.Equal(t, codes.Internal, status.Code(err))
}
