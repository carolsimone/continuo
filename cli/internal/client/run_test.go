package client

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// scriptedRunServer answers StartRun and ListSchedules from a script of
// errors: call n fails with errs[n] while there is one, then succeeds. It
// records the request id and the user id of every StartRun, every ListNodes
// request, and counts the calls of each RPC.
type scriptedRunServer struct {
	runv1.UnimplementedRunServiceServer

	mu                   sync.Mutex
	errs                 []error
	startCalls           int
	startIDs             []string
	listCalls            int
	gotUserID            string
	gotSingleNode        *runv1.StartSingleNodeRunRequest
	gotPreviewSingleNode *runv1.PreviewSingleNodeRunRequest
	gotCancel            *runv1.CancelActiveRunRequest
	gotAttempts          *runv1.ListRunAttemptsRequest
	gotQueries           *runv1.ListAttemptQueriesRequest
	gotRuns              *runv1.ListRunsRequest
	gotNodes             []*runv1.ListNodesRequest
	gotRunID             string
	getRunCalls          int

	cancelRunCalls int
	gotCancelRun   *runv1.CancelRunRequest
	rerunCalls     int
	gotRerun       *runv1.StartRerunRequest
	rebaseCalls    int
	gotRebase      *runv1.StartRebaseRequest
	previewCalls   int
	gotPreview     *runv1.PreviewRebaseRequest
	gotRunUserID   string
}

// scriptedErr returns errs[call-1] when the script has an error for that call.
func (s *scriptedRunServer) scriptedErr(call int) error {
	if len(s.errs) >= call {
		return s.errs[call-1]
	}
	return nil
}

func userIDOf(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("x-continuo-user-id"); len(v) > 0 {
			return v[0]
		}
	}
	return ""
}

func (s *scriptedRunServer) CancelRun(_ context.Context, req *runv1.CancelRunRequest) (*runv1.RunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelRunCalls++
	s.gotCancelRun = req
	if err := s.scriptedErr(s.cancelRunCalls); err != nil {
		return nil, err
	}
	return &runv1.RunResponse{Run: &runv1.Run{RunId: req.GetRunId(), Status: "cancelling"}}, nil
}

func (s *scriptedRunServer) StartRerun(ctx context.Context, req *runv1.StartRerunRequest) (*runv1.StartRerunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rerunCalls++
	s.gotRerun = req
	s.gotRunUserID = userIDOf(ctx)
	if err := s.scriptedErr(s.rerunCalls); err != nil {
		return nil, err
	}
	return &runv1.StartRerunResponse{RunId: "r4", ScheduleName: "daily"}, nil
}

func (s *scriptedRunServer) StartRebase(ctx context.Context, req *runv1.StartRebaseRequest) (*runv1.StartRebaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rebaseCalls++
	s.gotRebase = req
	s.gotRunUserID = userIDOf(ctx)
	if err := s.scriptedErr(s.rebaseCalls); err != nil {
		return nil, err
	}
	return &runv1.StartRebaseResponse{RunId: "r5", ScheduleName: "daily"}, nil
}

func (s *scriptedRunServer) PreviewRebase(_ context.Context, req *runv1.PreviewRebaseRequest) (*runv1.PreviewRebaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.previewCalls++
	s.gotPreview = req
	if err := s.scriptedErr(s.previewCalls); err != nil {
		return nil, err
	}
	return &runv1.PreviewRebaseResponse{ReleaseId: "rel-9"}, nil
}

func (s *scriptedRunServer) GetRun(_ context.Context, req *runv1.GetRunRequest) (*runv1.RunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getRunCalls++
	s.gotRunID = req.GetRunId()
	if len(s.errs) >= s.getRunCalls && s.errs[s.getRunCalls-1] != nil {
		return nil, s.errs[s.getRunCalls-1]
	}
	return &runv1.RunResponse{Run: &runv1.Run{RunId: req.GetRunId()}}, nil
}

func (s *scriptedRunServer) GetRunGraph(_ context.Context, req *runv1.GetRunGraphRequest) (*runv1.GetRunGraphResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotRunID = req.GetRunId()
	return &runv1.GetRunGraphResponse{RunPromotionSeq: 4}, nil
}

func (s *scriptedRunServer) ListRuns(_ context.Context, req *runv1.ListRunsRequest) (*runv1.ListRunsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotRuns = req
	return &runv1.ListRunsResponse{TotalCount: 9}, nil
}

func (s *scriptedRunServer) ListNodes(_ context.Context, req *runv1.ListNodesRequest) (*runv1.ListNodesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotNodes = append(s.gotNodes, req)
	return &runv1.ListNodesResponse{TotalCount: 7}, nil
}

func (s *scriptedRunServer) ListRunAttempts(_ context.Context, req *runv1.ListRunAttemptsRequest) (*runv1.ListRunAttemptsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotAttempts = req
	return &runv1.ListRunAttemptsResponse{TotalCount: 3}, nil
}

func (s *scriptedRunServer) ListAttemptQueries(_ context.Context, req *runv1.ListAttemptQueriesRequest) (*runv1.ListAttemptQueriesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotQueries = req
	return &runv1.ListAttemptQueriesResponse{TotalCount: 312}, nil
}

func (s *scriptedRunServer) StartRun(ctx context.Context, req *runv1.StartRunRequest) (*runv1.StartRunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startCalls++
	s.startIDs = append(s.startIDs, req.GetRequestId())
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("x-continuo-user-id"); len(v) > 0 {
			s.gotUserID = v[0]
		}
	}
	if len(s.errs) >= s.startCalls && s.errs[s.startCalls-1] != nil {
		return nil, s.errs[s.startCalls-1]
	}
	return &runv1.StartRunResponse{RunId: "r1"}, nil
}

func (s *scriptedRunServer) ListSchedules(context.Context, *runv1.ListSchedulesRequest) (*runv1.ListSchedulesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	if len(s.errs) >= s.listCalls && s.errs[s.listCalls-1] != nil {
		return nil, s.errs[s.listCalls-1]
	}
	return &runv1.ListSchedulesResponse{}, nil
}

func (s *scriptedRunServer) StartSingleNodeRun(_ context.Context, req *runv1.StartSingleNodeRunRequest) (*runv1.StartSingleNodeRunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotSingleNode = req
	return &runv1.StartSingleNodeRunResponse{RunId: "r2"}, nil
}

func (s *scriptedRunServer) PreviewSingleNodeRun(_ context.Context, req *runv1.PreviewSingleNodeRunRequest) (*runv1.PreviewSingleNodeRunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotPreviewSingleNode = req
	return &runv1.PreviewSingleNodeRunResponse{ReleaseId: "rel-9"}, nil
}

func (s *scriptedRunServer) CancelActiveRun(_ context.Context, req *runv1.CancelActiveRunRequest) (*runv1.CancelActiveRunResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gotCancel = req
	return &runv1.CancelActiveRunResponse{RunId: "r3"}, nil
}

// dialScripted serves srv over an in-memory connection and returns a client
// built with the production dial options, with the retry delays shortened so
// tests do not sleep.
func dialScripted(t *testing.T, srv *scriptedRunServer) *runGRPCClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	g := grpc.NewServer()
	runv1.RegisterRunServiceServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)

	prev := retryDelays
	retryDelays = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { retryDelays = prev })

	opts := append(runDialOptions(),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &runGRPCClient{conn: conn, api: runv1.NewRunServiceClient(conn)}
}

func TestRunClient_RetriesACommandOnUnavailableWithTheSameRequestID(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "connection reset")
	srv := &scriptedRunServer{errs: []error{unavailable, unavailable}}
	c := dialScripted(t, srv)

	resp, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.NoError(t, err, "the third try succeeds")
	assert.Equal(t, "r1", resp.GetRunId())
	assert.Equal(t, 3, srv.startCalls, "a command is tried up to three times")
	assert.Equal(t, []string{"5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b"}, srv.startIDs,
		"every try carries the id of the first")
}

func TestRunClient_RetriesACommandOnAbortedWithTheSameRequestID(t *testing.T) {
	aborted := status.Error(codes.Aborted, "the request id is claimed by calls that keep rolling back")
	srv := &scriptedRunServer{errs: []error{aborted, aborted}}
	c := dialScripted(t, srv)

	resp, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.NoError(t, err, "the third try succeeds")
	assert.Equal(t, "r1", resp.GetRunId())
	assert.Equal(t, 3, srv.startCalls, "a command refused ABORTED is tried up to three times")
	assert.Equal(t, []string{"5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b"}, srv.startIDs,
		"every try carries the id of the first")
}

func TestRunClient_GivesUpAfterThreeTriesOnAborted(t *testing.T) {
	aborted := status.Error(codes.Aborted, "contended")
	srv := &scriptedRunServer{errs: []error{aborted, aborted, aborted, aborted}}
	c := dialScripted(t, srv)

	_, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.Error(t, err)
	assert.Equal(t, codes.Aborted, status.Code(err))
	assert.Equal(t, 3, srv.startCalls)
}

func TestRunClient_DoesNotRetryAReadOnAborted(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.Aborted, "aborted")}}
	c := dialScripted(t, srv)

	_, err := c.ListAllSchedules(context.Background())
	require.Error(t, err)
	assert.Equal(t, 1, srv.listCalls, "a read is sent once")
}

func TestRunClient_DoesNotRetryAReusedRequestID(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.AlreadyExists, "request_id reused with different parameters")}}
	c := dialScripted(t, srv)

	_, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.Error(t, err)
	assert.Equal(t, 1, srv.startCalls, "the same id with other parameters cannot succeed on a retry")
}

func TestRunClient_GivesUpAfterThreeTriesOnUnavailable(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "down")
	srv := &scriptedRunServer{errs: []error{unavailable, unavailable, unavailable, unavailable}}
	c := dialScripted(t, srv)

	_, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Equal(t, 3, srv.startCalls)
}

func TestRunClient_DoesNotRetryACommandThatFailedForAnotherReason(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.FailedPrecondition, "a run is already active")}}
	c := dialScripted(t, srv)

	_, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.Error(t, err)
	assert.Equal(t, 1, srv.startCalls)
}

func TestRunClient_DoesNotRetryAMaintenanceRefusal(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.Unavailable, "continuo is in maintenance mode")}}
	lis := bufconn.Listen(1024 * 1024)
	g := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		resp, err := h(ctx, req)
		if err != nil {
			_ = grpc.SetTrailer(ctx, metadata.Pairs(maintenanceTrailerKey, "true"))
		}
		return resp, err
	}))
	runv1.RegisterRunServiceServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)

	opts := append(runDialOptions(),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	c := &runGRPCClient{conn: conn, api: runv1.NewRunServiceClient(conn)}

	_, err = c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.Error(t, err)
	assert.Equal(t, 1, srv.startCalls, "maintenance lasts until an operator ends it; a retry cannot succeed")
}

func TestRunClient_DoesNotRetryARead(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.Unavailable, "connection reset")}}
	c := dialScripted(t, srv)

	_, err := c.ListAllSchedules(context.Background())
	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Equal(t, 1, srv.listCalls, "a read is sent once")
}

func TestRetryDelays_AreOneHundredThenFourHundredMilliseconds(t *testing.T) {
	assert.Equal(t, []time.Duration{100 * time.Millisecond, 400 * time.Millisecond}, retryDelays)
}

func TestRunClient_StopsRetryingWhenTheContextEnds(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "down")
	srv := &scriptedRunServer{errs: []error{unavailable, unavailable}}
	c := dialScripted(t, srv)
	retryDelays = []time.Duration{time.Hour, time.Hour}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.StartScheduleRun(ctx, "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second, "the wait between tries ends with the context")
}

func TestStartScheduleRun_SetsUserIDMetadata(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)
	_, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "okta.example.com|alice")
	require.NoError(t, err)
	assert.Equal(t, "okta.example.com|alice", srv.gotUserID)
}

func TestStartScheduleRun_EmptyActorSetsNoMetadata(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)
	_, err := c.StartScheduleRun(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "")
	require.NoError(t, err)
	assert.Equal(t, "", srv.gotUserID)
}

func TestStartNodeRun_SendsTheRequestIDAndTheMetadataMode(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)
	const id = "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b"

	_, err := c.StartNodeRun(context.Background(), id, "svc", "sch", "tbl", "", "")
	require.NoError(t, err)
	assert.Equal(t, id, srv.gotSingleNode.GetRequestId())
	assert.Equal(t, "latest", srv.gotSingleNode.GetMetadataSource())
	assert.Empty(t, srv.gotSingleNode.GetSourceRunId())
	assert.Empty(t, srv.gotSingleNode.GetOperation())

	_, err = c.StartNodeFullRefresh(context.Background(), id, "svc", "sch", "tbl", "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "", []string{"bi.a", "bi.b"})
	require.NoError(t, err)
	assert.Equal(t, []string{"bi.a", "bi.b"}, srv.gotSingleNode.GetAcknowledgedDependents())
	assert.Equal(t, "release_of_run", srv.gotSingleNode.GetMetadataSource())
	assert.Equal(t, "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", srv.gotSingleNode.GetSourceRunId())
	assert.Equal(t, "full_refresh", srv.gotSingleNode.GetOperation())

	_, err = c.StartNodeTest(context.Background(), id, "svc", "sch", "tbl", "", "")
	require.NoError(t, err)
	assert.Equal(t, "test", srv.gotSingleNode.GetOperation())

	_, err = c.StartNodeBuild(context.Background(), id, "svc", "sch", "tbl", "", "")
	require.NoError(t, err)
	assert.Equal(t, "build", srv.gotSingleNode.GetOperation())
}

// A full refresh preview asks for the full_refresh of the node on the latest
// release, or on the release of the source run when one is named, with the
// acknowledged objects.
func TestPreviewNodeFullRefresh_SendsTheRequestAFullRefreshWould(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)

	resp, err := c.PreviewNodeFullRefresh(context.Background(), "svc", "sch", "tbl", "", []string{"bi.a"})
	require.NoError(t, err)
	assert.Equal(t, "rel-9", resp.GetReleaseId())
	assert.Equal(t, "full_refresh", srv.gotPreviewSingleNode.GetOperation())
	assert.Equal(t, "latest", srv.gotPreviewSingleNode.GetMetadataSource())
	assert.Empty(t, srv.gotPreviewSingleNode.GetSourceRunId())
	assert.Equal(t, []string{"bi.a"}, srv.gotPreviewSingleNode.GetAcknowledgedDependents())
	assert.Equal(t, []string{"svc", "sch", "tbl"}, []string{srv.gotPreviewSingleNode.GetProjectName(),
		srv.gotPreviewSingleNode.GetSchemaName(), srv.gotPreviewSingleNode.GetTableName()})

	_, err = c.PreviewNodeFullRefresh(context.Background(), "svc", "sch", "tbl", "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", nil)
	require.NoError(t, err)
	assert.Equal(t, "release_of_run", srv.gotPreviewSingleNode.GetMetadataSource())
	assert.Equal(t, "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", srv.gotPreviewSingleNode.GetSourceRunId())
}

func TestCancelSchedule_SendsTheRequestIDAndWhoCancelled(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)

	resp, err := c.CancelSchedule(context.Background(), "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", "daily", "bad data", "alice")
	require.NoError(t, err)
	assert.Equal(t, "r3", resp.GetRunId())
	assert.Equal(t, "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b", srv.gotCancel.GetRequestId())
	assert.Equal(t, "daily", srv.gotCancel.GetScheduleName())
	assert.Equal(t, "bad data", srv.gotCancel.GetCancellationReason())
	assert.Equal(t, "alice", srv.gotCancel.GetCancelledBy())
}

func TestRunClient_RunReadsForwardTheirArguments(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)
	ctx := context.Background()

	run, err := c.GetRun(ctx, "run-1")
	require.NoError(t, err)
	assert.Equal(t, "run-1", run.GetRun().GetRunId())

	graph, err := c.GetRunGraph(ctx, "run-2")
	require.NoError(t, err)
	assert.Equal(t, int64(4), graph.GetRunPromotionSeq())
	assert.Equal(t, "run-2", srv.gotRunID)

	runs, err := c.ListRuns(ctx, "daily", 25, 50)
	require.NoError(t, err)
	assert.Equal(t, int32(9), runs.GetTotalCount())
	assert.Equal(t, "daily", srv.gotRuns.GetScheduleName())
	assert.Equal(t, int32(25), srv.gotRuns.GetPageSize())
	assert.Equal(t, int32(50), srv.gotRuns.GetPageOffset())

	attempts, err := c.ListRunAttempts(ctx, "run-3", "task-1", 200, 400)
	require.NoError(t, err)
	assert.Equal(t, int32(3), attempts.GetTotalCount())
	assert.Equal(t, "run-3", srv.gotAttempts.GetRunId())
	assert.Equal(t, "task-1", srv.gotAttempts.GetTaskId())
	assert.Equal(t, int32(200), srv.gotAttempts.GetPageSize())
	assert.Equal(t, int32(400), srv.gotAttempts.GetPageOffset())

	queries, err := c.ListAttemptQueries(ctx, "task-1", 2)
	require.NoError(t, err)
	assert.Equal(t, int64(312), queries.GetTotalCount())
	assert.Equal(t, "task-1", srv.gotQueries.GetTaskId())
	assert.Equal(t, int32(2), srv.gotQueries.GetAttempt())
}

// ListNodes sends dormant_only exactly as it is asked, with every other
// argument: true keeps only the dormant nodes, false lists every node.
func TestRunClient_ListNodesSendsDormantOnly(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)
	ctx := context.Background()

	nodes, err := c.ListNodes(ctx, "orders", "core", "test", true, 20, 40)
	require.NoError(t, err)
	assert.Equal(t, int32(7), nodes.GetTotalCount())
	_, err = c.ListNodes(ctx, "", "", "", false, 0, 0)
	require.NoError(t, err)

	require.Len(t, srv.gotNodes, 2)
	asked := srv.gotNodes[0]
	assert.True(t, asked.GetDormantOnly())
	assert.Equal(t, "orders", asked.GetSearch())
	assert.Equal(t, "core", asked.GetProjectName())
	assert.Equal(t, "test", asked.GetOperation())
	assert.Equal(t, int32(20), asked.GetLimit())
	assert.Equal(t, int32(40), asked.GetOffset())
	assert.False(t, srv.gotNodes[1].GetDormantOnly(), "a list not asked for dormant nodes sends dormant_only false")
}

func TestRunClient_DoesNotRetryAGetRunOnUnavailable(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.Unavailable, "connection reset")}}
	c := dialScripted(t, srv)

	_, err := c.GetRun(context.Background(), "run-1")

	require.Error(t, err)
	assert.Equal(t, 1, srv.getRunCalls, "a read is sent once")
}

func TestCancelRun_SendsTheRunTheReasonAndWhoCancelled(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)

	resp, err := c.CancelRun(context.Background(), "run-1", "bad data", "alice")
	require.NoError(t, err)
	assert.Equal(t, "cancelling", resp.GetRun().GetStatus())
	assert.Equal(t, "run-1", srv.gotCancelRun.GetRunId())
	assert.Equal(t, "bad data", srv.gotCancelRun.GetCancellationReason())
	assert.Equal(t, "alice", srv.gotCancelRun.GetCancelledBy())
}

// CancelRun carries no request id, so a repeat is not known to the server as
// the same call: it is sent once and its error returned.
func TestRunClient_DoesNotRetryCancelRunOnUnavailable(t *testing.T) {
	srv := &scriptedRunServer{errs: []error{status.Error(codes.Unavailable, "connection reset")}}
	c := dialScripted(t, srv)

	_, err := c.CancelRun(context.Background(), "run-1", "why", "")

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Equal(t, 1, srv.cancelRunCalls, "a cancel by run id is sent once")
}

func TestStartRerun_SendsTheRequestIDTheSourceAndTheActor(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)

	resp, err := c.StartRerun(context.Background(), testRequestID, "run-1", "alice")
	require.NoError(t, err)
	assert.Equal(t, "r4", resp.GetRunId())
	assert.Equal(t, testRequestID, srv.gotRerun.GetRequestId())
	assert.Equal(t, "run-1", srv.gotRerun.GetSourceRunId())
	assert.Equal(t, "alice", srv.gotRunUserID)
}

func TestRunClient_RetriesARerunOnUnavailableWithTheSameRequestID(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "connection reset")
	srv := &scriptedRunServer{errs: []error{unavailable, unavailable}}
	c := dialScripted(t, srv)

	_, err := c.StartRerun(context.Background(), testRequestID, "run-1", "")

	require.NoError(t, err, "the third try succeeds")
	assert.Equal(t, 3, srv.rerunCalls)
	assert.Equal(t, testRequestID, srv.gotRerun.GetRequestId())
}

func TestStartRebase_SendsTheRequestIDTheReleaseTheOptionAndTheActor(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)

	resp, err := c.StartRebase(context.Background(), testRequestID, "run-1", "rel-9", true, "alice")
	require.NoError(t, err)
	assert.Equal(t, "r5", resp.GetRunId())
	assert.Equal(t, testRequestID, srv.gotRebase.GetRequestId())
	assert.Equal(t, "run-1", srv.gotRebase.GetSourceRunId())
	assert.Equal(t, "rel-9", srv.gotRebase.GetExpectedReleaseId())
	assert.True(t, srv.gotRebase.GetIncludeChangedUpstream())
	assert.Equal(t, "alice", srv.gotRunUserID)
}

func TestRunClient_RetriesARebaseOnAbortedWithTheSameRequestID(t *testing.T) {
	aborted := status.Error(codes.Aborted, "contended")
	srv := &scriptedRunServer{errs: []error{aborted}}
	c := dialScripted(t, srv)

	_, err := c.StartRebase(context.Background(), testRequestID, "run-1", "rel-9", false, "")

	require.NoError(t, err)
	assert.Equal(t, 2, srv.rebaseCalls)
	assert.Equal(t, testRequestID, srv.gotRebase.GetRequestId())
}

func TestPreviewRebase_SendsTheSourceAndTheOptionAndIsSentOnce(t *testing.T) {
	srv := &scriptedRunServer{}
	c := dialScripted(t, srv)

	resp, err := c.PreviewRebase(context.Background(), "run-1", true)
	require.NoError(t, err)
	assert.Equal(t, "rel-9", resp.GetReleaseId())
	assert.Equal(t, "run-1", srv.gotPreview.GetSourceRunId())
	assert.True(t, srv.gotPreview.GetIncludeChangedUpstream())

	failing := &scriptedRunServer{errs: []error{status.Error(codes.Unavailable, "down")}}
	_, err = dialScripted(t, failing).PreviewRebase(context.Background(), "run-1", false)
	require.Error(t, err)
	assert.Equal(t, 1, failing.previewCalls, "a read is sent once")
}

const testRequestID = "5d21c0de-7b4d-4e8f-9a1b-2c3d4e5f6a7b"
