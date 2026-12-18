package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// The server serves run.v1.RunService and run.v1.FailedLogErasure, and no
// other service beside gRPC reflection: a call to either service the server
// was given reaches it. The server runs in maintenance mode, which refuses
// no FailedLogErasure call.
func TestServer_ServesRunServiceAndFailedLogErasureOnly(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := NewServer(lis, runv1.UnimplementedRunServiceServer{}, runv1.UnimplementedFailedLogErasureServer{}, logger, true)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	conn, err := grpclib.NewClient(srv.Addr(), grpclib.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	// The generated stub of an unimplemented method answers Unimplemented,
	// which only a registered RunService can.
	_, err = runv1.NewRunServiceClient(conn).GetRun(context.Background(), &runv1.GetRunRequest{})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "GetRun")
	_, err = runv1.NewFailedLogErasureClient(conn).EraseTenant(context.Background(), &runv1.EraseTenantRequest{})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "EraseTenant")

	var served []string
	for name := range srv.grpcServer.GetServiceInfo() {
		if !strings.HasPrefix(name, "grpc.reflection.") {
			served = append(served, name)
		}
	}
	require.ElementsMatch(t, []string{
		runv1.RunService_ServiceDesc.ServiceName, runv1.FailedLogErasure_ServiceDesc.ServiceName,
	}, served)
}
