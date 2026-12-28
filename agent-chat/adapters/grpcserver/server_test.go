package grpcserver_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/carolsimone/continuo/agent-chat/domain/repository/repositorytest"

	"github.com/carolsimone/continuo/agent-chat/adapters/cliexec"
	"github.com/carolsimone/continuo/agent-chat/adapters/grpcserver"
	"github.com/carolsimone/continuo/agent-chat/adapters/ratelimit"
	"github.com/carolsimone/continuo/agent-chat/domain"
	agentchatv1 "github.com/carolsimone/continuo/agent-chat/proto/agentchat/v1"
	"github.com/carolsimone/continuo/agent-chat/service/chat"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type fakeProvider struct{}

func (fakeProvider) StreamTurn(_ context.Context, _ ports.TurnRequest, onDelta func(string)) (*ports.TurnResult, error) {
	onDelta("All ")
	onDelta("good.")
	return &ports.TurnResult{Blocks: []domain.Content{domain.TextContent{Text: "All good."}}, StopReason: ports.StopEndTurn, RefusalCategory: ports.RefusalNone}, nil
}

type emptyCatalog struct{}

func (emptyCatalog) Tools() []ports.ToolDef              { return nil }
func (emptyCatalog) Lookup(string) (ports.ToolDef, bool) { return ports.ToolDef{}, false }

type noopExecutor struct{}

func (noopExecutor) Execute(context.Context, string, uuid.UUID, ports.ToolCall) ports.ToolResult {
	return ports.ToolResult{}
}

func dialServer(t *testing.T) agentchatv1.AgentChatClient {
	return dialServerWithCap(t, 0)
}

func dialServerWithCap(t *testing.T, maxSessions int) agentchatv1.AgentChatClient {
	return dialServerFor(t, fakeProvider{}, emptyCatalog{}, repositorytest.NewFakeThreadRepository(), maxSessions)
}

func dialServerFor(t *testing.T, provider ports.LLMProvider, catalog ports.ToolCatalog, repo *repositorytest.FakeThreadRepository, maxSessions int) agentchatv1.AgentChatClient {
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	deps := chat.Deps{
		Provider: provider, Catalog: catalog, Executor: noopExecutor{},
		Repo: repo, Limiter: ratelimit.NewMemory(100),
		Cfg: chat.Config{SystemPrompt: "s", MaxIterations: 3, MaxTurnTokens: 100000, WindowTokens: 100000, ConfirmTTL: time.Second, CLIName: "continuo"},
	}
	agentchatv1.RegisterAgentChatServer(srv, grpcserver.NewServer(deps, nil, maxSessions))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return agentchatv1.NewAgentChatClient(conn)
}

func TestChat_OpenThenMessageStreamsTextAndFinal(t *testing.T) {
	client := dialServer(t)
	stream, err := client.Chat(context.Background())
	require.NoError(t, err)

	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_Open{Open: &agentchatv1.Open{UserId: "alice"}}}))

	ev, err := stream.Recv()
	require.NoError(t, err)
	threadID := ev.GetThread().GetThreadId()
	assert.NotEmpty(t, threadID)

	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_UserMessage{UserMessage: &agentchatv1.UserMessage{Text: "hi"}}}))

	var sawText, sawFinal bool
	for !sawFinal {
		ev, err = stream.Recv()
		require.NoError(t, err)
		if ev.GetText() != nil {
			sawText = true
		}
		if ev.GetFinal() != nil {
			sawFinal = true
			assert.Equal(t, "All good.", ev.GetFinal().GetText())
		}
	}
	assert.True(t, sawText)
}

func TestChat_FirstEventMustBeOpen(t *testing.T) {
	client := dialServer(t)
	stream, err := client.Chat(context.Background())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_UserMessage{UserMessage: &agentchatv1.UserMessage{Text: "hi"}}}))
	_, err = stream.Recv()
	assert.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestChat_RejectsBeyondConcurrentSessionCap(t *testing.T) {
	client := dialServerWithCap(t, 1)

	// First session: open it and keep it live (do not close the stream).
	s1, err := client.Chat(context.Background())
	require.NoError(t, err)
	require.NoError(t, s1.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_Open{Open: &agentchatv1.Open{UserId: "alice"}}}))
	ev, err := s1.Recv()
	require.NoError(t, err)
	require.NotEmpty(t, ev.GetThread().GetThreadId())

	// Second session: the cap of 1 is reached, so the server rejects the stream
	// at open, before reading any client event — Recv surfaces ResourceExhausted
	// without a Send. (Sending here would race the server's teardown: a Send on
	// an already-terminated stream returns io.EOF, not the rejection status.)
	s2, err := client.Chat(context.Background())
	require.NoError(t, err)
	_, err = s2.Recv()
	require.Error(t, err)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))

	// Free the first slot; a new session is admitted again.
	require.NoError(t, s1.CloseSend())
	// Give the server a moment to release the slot as the stream tears down.
	assert.Eventually(t, func() bool {
		s3, err := client.Chat(context.Background())
		if err != nil {
			return false
		}
		if err := s3.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_Open{Open: &agentchatv1.Open{UserId: "carol"}}}); err != nil {
			return false
		}
		ev, err := s3.Recv()
		return err == nil && ev.GetThread().GetThreadId() != ""
	}, 2*time.Second, 20*time.Millisecond)
}

type refusingProvider struct{}

func (refusingProvider) StreamTurn(_ context.Context, _ ports.TurnRequest, onDelta func(string)) (*ports.TurnResult, error) {
	onDelta("Here is how ")
	return &ports.TurnResult{StopReason: ports.StopRefusal, RefusalCategory: "cyber", Model: "claude-opus-5-5"}, nil
}

// A Model refusal reaches the client as a model_refusal notice with its text.
func TestChat_ARefusalSendsAModelRefusalNotice(t *testing.T) {
	client := dialServerFor(t, refusingProvider{}, emptyCatalog{}, repositorytest.NewFakeThreadRepository(), 0)
	stream, err := client.Chat(context.Background())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_Open{Open: &agentchatv1.Open{UserId: "alice"}}}))
	_, err = stream.Recv()
	require.NoError(t, err)
	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_UserMessage{UserMessage: &agentchatv1.UserMessage{Text: "hi"}}}))

	for {
		ev, err := stream.Recv()
		require.NoError(t, err)
		require.Nil(t, ev.GetFinal(), "a refused turn ends with its notice")
		if n := ev.GetNotice(); n != nil {
			assert.Equal(t, "model_refusal", n.GetCode())
			assert.Equal(t, domain.NewNotice(domain.NoticeModelRefusal).Text, n.GetText())
			return
		}
	}
}

// A resumed thread's history carries its notices where they happened, and
// never a thinking row.
func TestChat_HistoryReplaysNoticesAndNoThinkingRow(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	ctx := context.Background()
	th, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	for _, m := range []struct {
		role    domain.Role
		content domain.Content
	}{
		{domain.RoleUser, domain.TextContent{Text: "list"}},
		{domain.RoleThinking, domain.ThinkingContent{Signature: "sig"}},
		{domain.RoleAssistant, domain.TextContent{Text: "a, b"}},
		{domain.RoleNotice, domain.NewNotice(domain.NoticeCutOff)},
	} {
		_, err := repo.AppendMessage(ctx, th.ID, m.role, m.content)
		require.NoError(t, err)
	}

	client := dialServerFor(t, fakeProvider{}, emptyCatalog{}, repo, 0)
	stream, err := client.Chat(context.Background())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_Open{Open: &agentchatv1.Open{UserId: "alice", ThreadId: th.ID.String()}}}))
	_, err = stream.Recv() // thread
	require.NoError(t, err)
	ev, err := stream.Recv()
	require.NoError(t, err)

	got := ev.GetHistory().GetMessages()
	require.Len(t, got, 3)
	assert.Equal(t, "user", got[0].GetRole())
	assert.Equal(t, "assistant", got[1].GetRole())
	assert.Equal(t, "notice", got[2].GetRole())
	assert.Equal(t, "cut_off", got[2].GetCode())
	assert.Equal(t, domain.NewNotice(domain.NoticeCutOff).Text, got[2].GetText())
}

// A resumed thread's history shows a tool call as the command the CLI runs for
// it, read from the catalog the CLI describes.
func TestChat_HistoryReplaysAToolCallAsItsCommand(t *testing.T) {
	catalog, err := cliexec.NewCatalogFromDescribe([]byte(`{"commands":[{"path":"schedule status","args":["<schedule-name>"]}]}`))
	require.NoError(t, err)
	repo := repositorytest.NewFakeThreadRepository()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	th, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, th.ID, domain.RoleToolCall,
		domain.ToolCallContent{CallID: "c1", Tool: "schedule_status", Args: map[string]string{"schedule-name": "daily"}})
	require.NoError(t, err)

	client := dialServerFor(t, fakeProvider{}, catalog, repo, 0)
	stream, err := client.Chat(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&agentchatv1.ClientEvent{Event: &agentchatv1.ClientEvent_Open{Open: &agentchatv1.Open{UserId: "alice", ThreadId: th.ID.String()}}}))
	_, err = stream.Recv() // thread
	require.NoError(t, err)
	ev, err := stream.Recv()
	require.NoError(t, err)

	got := ev.GetHistory().GetMessages()
	require.Len(t, got, 1)
	assert.Equal(t, "tool", got[0].GetRole())
	assert.Equal(t, "continuo schedule status daily", got[0].GetCommand())
}
