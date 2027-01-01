package release

import (
	"context"
	"net"
	"testing"

	"github.com/carolsimone/continuo/cli/internal/client"
	releasev1 "github.com/carolsimone/continuo/cli/proto/release/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fakeReleaseClient answers from the releases it holds and, like
// release-controller, refuses the id of any other one. err, when set, is what
// every read returns instead. release-controller's own server is in another
// module, so the contract test below holds the fake to the real client only;
// release-controller's suite tests what that server answers.
type fakeReleaseClient struct {
	notices []*releasev1.GetReleaseNoticesResponse
	err     error
}

func (f *fakeReleaseClient) GetReleaseNotices(_ context.Context, releaseID string) (*releasev1.GetReleaseNoticesResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	for _, held := range f.notices {
		if held.GetReleaseId() == releaseID {
			return held, nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "no candidate release %q", releaseID)
}

func (f *fakeReleaseClient) Close() error { return nil }

// releaseQueryServer serves the releases a fake holds over gRPC.
type releaseQueryServer struct {
	releasev1.UnimplementedReleaseQueryServer
	releases *fakeReleaseClient
}

func (s releaseQueryServer) GetReleaseNotices(ctx context.Context, req *releasev1.GetReleaseNoticesRequest) (*releasev1.GetReleaseNoticesResponse, error) {
	return s.releases.GetReleaseNotices(ctx, req.GetReleaseId())
}

// dialReleases is the client the CLI dials release-controller with, connected to a
// gRPC server that serves the releases fake holds.
func dialReleases(t *testing.T, fake *fakeReleaseClient) client.ReleaseClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	releasev1.RegisterReleaseQueryServer(server, releaseQueryServer{releases: fake})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	dialled, err := client.NewReleaseClient(t.Context(), listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = dialled.Close() })
	return dialled
}

// TestReleaseClient_ReadsTheNoticesOfALargeRelease reads 30,000 notices, an answer
// larger than the 4 MiB a gRPC client takes by default.
func TestReleaseClient_ReadsTheNoticesOfALargeRelease(t *testing.T) {
	large := &releasev1.GetReleaseNoticesResponse{ReleaseId: "rel-large", Status: "promoted"}
	for range 30000 {
		large.Notices = append(large.Notices, designNotice())
	}
	require.Greater(t, proto.Size(large), 4<<20)

	got, err := dialReleases(t, &fakeReleaseClient{notices: []*releasev1.GetReleaseNoticesResponse{large}}).GetReleaseNotices(t.Context(), "rel-large")
	require.NoError(t, err)
	assert.Len(t, got.GetNotices(), 30000)
}

// TestReleaseClient_TheFakeAnswersAsTheRealClient makes the same reads through
// the fake of the command tests and through the client the CLI dials
// release-controller with, which reads the same releases from a gRPC server.
func TestReleaseClient_TheFakeAnswersAsTheRealClient(t *testing.T) {
	fake := &fakeReleaseClient{notices: []*releasev1.GetReleaseNoticesResponse{
		{ReleaseId: "rel-a", Status: "validating"},
		{ReleaseId: "rel-b", Status: "seed_building", Notices: []*releasev1.ReleaseNotice{designNotice()}},
	}}
	for name, c := range map[string]client.ReleaseClient{"fake": fake, "real": dialReleases(t, fake)} {
		t.Run(name, func(t *testing.T) {
			notices, err := c.GetReleaseNotices(t.Context(), "rel-b")
			require.NoError(t, err)
			assert.Equal(t, "seed_building", notices.GetStatus())
			require.Len(t, notices.GetNotices(), 1)
			assert.Equal(t, "finance.analytics.fx_rates", notices.GetNotices()[0].GetNodeId())

			_, err = c.GetReleaseNotices(t.Context(), "rel-x")
			assert.Equal(t, codes.NotFound, status.Code(err))
		})
	}
}
