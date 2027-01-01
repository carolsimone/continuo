package client

import (
	"context"

	releasev1 "github.com/carolsimone/continuo/cli/proto/release/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// maxReleaseRecvMsgSize is the largest answer the client takes from
// release-controller. A release has up to ten release check warnings per node, so
// the list of a large one is over the 4 MiB a gRPC client takes by default.
const maxReleaseRecvMsgSize = 32 * 1024 * 1024

// ReleaseClient is the narrow interface the release commands depend on.
type ReleaseClient interface {
	GetReleaseNotices(ctx context.Context, releaseID string) (*releasev1.GetReleaseNoticesResponse, error)
	GetReleaseWarnings(ctx context.Context, releaseID string) (*releasev1.GetReleaseWarningsResponse, error)
	Close() error
}

// NewReleaseClient dials release-controller. The returned client must be
// Closed by the caller.
func NewReleaseClient(_ context.Context, endpoint string) (ReleaseClient, error) {
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(maintenanceInterceptor),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxReleaseRecvMsgSize)))
	if err != nil {
		return nil, err
	}
	return &releaseGRPCClient{conn: conn, api: releasev1.NewReleaseQueryClient(conn)}, nil
}

type releaseGRPCClient struct {
	conn *grpc.ClientConn
	api  releasev1.ReleaseQueryClient
}

func (c *releaseGRPCClient) GetReleaseNotices(ctx context.Context, releaseID string) (*releasev1.GetReleaseNoticesResponse, error) {
	return c.api.GetReleaseNotices(ctx, &releasev1.GetReleaseNoticesRequest{ReleaseId: releaseID})
}

func (c *releaseGRPCClient) GetReleaseWarnings(ctx context.Context, releaseID string) (*releasev1.GetReleaseWarningsResponse, error) {
	return c.api.GetReleaseWarnings(ctx, &releasev1.GetReleaseWarningsRequest{ReleaseId: releaseID})
}

func (c *releaseGRPCClient) Close() error { return c.conn.Close() }
