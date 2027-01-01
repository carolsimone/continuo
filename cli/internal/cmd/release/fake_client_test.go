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
	notices  []*releasev1.GetReleaseNoticesResponse
	warnings []*releasev1.GetReleaseWarningsResponse
	err      error
}

func (f *fakeReleaseClient) GetReleaseNotices(_ context.Context, releaseID string) (*releasev1.GetReleaseNoticesResponse, error) {
	return answerFor(releaseID, f.notices, f.err)
}

func (f *fakeReleaseClient) GetReleaseWarnings(_ context.Context, releaseID string) (*releasev1.GetReleaseWarningsResponse, error) {
	return answerFor(releaseID, f.warnings, f.err)
}

func (f *fakeReleaseClient) Close() error { return nil }

func answerFor[T interface{ GetReleaseId() string }](releaseID string, held []T, err error) (T, error) {
	var none T
	if err != nil {
		return none, err
	}
	for _, answer := range held {
		if answer.GetReleaseId() == releaseID {
			return answer, nil
		}
	}
	return none, status.Errorf(codes.NotFound, "no candidate release %q", releaseID)
}

// releaseQueryServer serves the releases a fake holds over gRPC.
type releaseQueryServer struct {
	releasev1.UnimplementedReleaseQueryServer
	releases *fakeReleaseClient
}

func (s releaseQueryServer) GetReleaseNotices(ctx context.Context, req *releasev1.GetReleaseNoticesRequest) (*releasev1.GetReleaseNoticesResponse, error) {
	return s.releases.GetReleaseNotices(ctx, req.GetReleaseId())
}

func (s releaseQueryServer) GetReleaseWarnings(ctx context.Context, req *releasev1.GetReleaseWarningsRequest) (*releasev1.GetReleaseWarningsResponse, error) {
	return s.releases.GetReleaseWarnings(ctx, req.GetReleaseId())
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

// TestReleaseClient_ReadsTheWarningsOfALargeRelease reads 30,000 warnings, an answer
// larger than the 4 MiB a gRPC client takes by default.
func TestReleaseClient_ReadsTheWarningsOfALargeRelease(t *testing.T) {
	large := &releasev1.GetReleaseWarningsResponse{ReleaseId: "rel-large", Status: "promoted"}
	for range 30000 {
		large.Warnings = append(large.Warnings, &releasev1.ReleaseWarning{NodeId: "sales.by_country", Message: totalHasNoSize})
	}
	require.Greater(t, proto.Size(large), 4<<20)

	got, err := dialReleases(t, &fakeReleaseClient{warnings: []*releasev1.GetReleaseWarningsResponse{large}}).GetReleaseWarnings(t.Context(), "rel-large")
	require.NoError(t, err)
	assert.Len(t, got.GetWarnings(), 30000)
}

// TestReleaseClient_TheFakeAnswersAsTheRealClient makes the same reads through
// the fake of the command tests and through the client the CLI dials
// release-controller with, which reads the same releases from a gRPC server.
func TestReleaseClient_TheFakeAnswersAsTheRealClient(t *testing.T) {
	fake := &fakeReleaseClient{
		notices: []*releasev1.GetReleaseNoticesResponse{
			{ReleaseId: "rel-a", Status: "validating"},
			{ReleaseId: "rel-b", Status: "seed_building", Notices: []*releasev1.ReleaseNotice{designNotice()}},
		},
		warnings: []*releasev1.GetReleaseWarningsResponse{
			{ReleaseId: "rel-a", Status: "validating"},
			{ReleaseId: "rel-b", Status: "promoted", Warnings: []*releasev1.ReleaseWarning{{NodeId: "sales.by_country", Message: totalHasNoSize}}},
		},
	}
	for name, c := range map[string]client.ReleaseClient{"fake": fake, "real": dialReleases(t, fake)} {
		t.Run(name, func(t *testing.T) {
			notices, err := c.GetReleaseNotices(t.Context(), "rel-b")
			require.NoError(t, err)
			assert.Equal(t, "seed_building", notices.GetStatus())
			require.Len(t, notices.GetNotices(), 1)
			assert.Equal(t, "finance.analytics.fx_rates", notices.GetNotices()[0].GetNodeId())

			warnings, err := c.GetReleaseWarnings(t.Context(), "rel-b")
			require.NoError(t, err)
			assert.Equal(t, "promoted", warnings.GetStatus())
			require.Len(t, warnings.GetWarnings(), 1)
			assert.Equal(t, "sales.by_country", warnings.GetWarnings()[0].GetNodeId())
			assert.Equal(t, totalHasNoSize, warnings.GetWarnings()[0].GetMessage())

			_, err = c.GetReleaseNotices(t.Context(), "rel-x")
			assert.Equal(t, codes.NotFound, status.Code(err))
			_, err = c.GetReleaseWarnings(t.Context(), "rel-x")
			assert.Equal(t, codes.NotFound, status.Code(err))
		})
	}
}
