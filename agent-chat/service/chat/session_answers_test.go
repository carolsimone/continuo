package chat

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingMetrics is a ports.ChatMetrics that keeps every answer it counts.
type recordingMetrics struct {
	mu      sync.Mutex
	answers []string
}

func (m *recordingMetrics) Answer(model string, stopReason ports.StopReason, category string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.answers = append(m.answers, model+"/"+string(stopReason)+"/"+category)
}

func (m *recordingMetrics) snapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string{}, m.answers...)
}

// answerSession runs a session over repo, resuming threadID when it is not
// empty, with metrics.
func answerSession(t *testing.T, repo *repositorytest.FakeThreadRepository, provider ports.LLMProvider, exec ports.ToolExecutor, defs map[string]ports.ToolDef, threadID string, metrics ports.ChatMetrics) (*Session, *recordingSink) {
	t.Helper()
	sink := newSink()
	s, err := NewSession(context.Background(), Deps{
		Provider: provider, Catalog: &fakeCatalog{defs: defs}, Executor: exec, Repo: repo,
		Limiter: allowAllLimiter{}, Metrics: metrics,
		Cfg: Config{
			SystemPrompt: "sys", MaxIterations: 5, MaxTurnTokens: 100000,
			WindowTokens: 100000, ConfirmTTL: time.Second, CLIName: "continuo",
		},
	}, "alice", threadID, sink)
	require.NoError(t, err)
	go s.Run(context.Background())
	t.Cleanup(s.Close)
	return s, sink
}

// row is a stored message as the tests compare it.
type row struct {
	Role    domain.Role
	Content domain.Content
	Refused bool
}

func rows(t *testing.T, repo *repositorytest.FakeThreadRepository, threadID uuid.UUID) []row {
	t.Helper()
	msgs, err := repo.ListMessages(context.Background(), threadID)
	require.NoError(t, err)
	out := []row{}
	for _, m := range msgs {
		out = append(out, row{m.Role, m.Content, m.Refused})
	}
	return out
}

func sent(msgs []domain.Message) []row {
	out := []row{}
	for _, m := range msgs {
		out = append(out, row{m.Role, m.Content, m.Refused})
	}
	return out
}

func user(text string) row {
	return row{Role: domain.RoleUser, Content: domain.TextContent{Text: text}}
}
func said(text string) row {
	return row{Role: domain.RoleAssistant, Content: domain.TextContent{Text: text}}
}
func thought(sig string) row {
	return row{Role: domain.RoleThinking, Content: domain.ThinkingContent{Signature: sig}}
}
func called(id string) row {
	return row{Role: domain.RoleToolCall, Content: domain.ToolCallContent{CallID: id, Tool: "schedule_status", Args: map[string]string{"schedule-name": "daily"}}}
}
func answered(id string) row {
	return row{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: id, Output: `{"ok":true}`}}
}
func noticed(code domain.NoticeCode) row {
	return row{Role: domain.RoleNotice, Content: domain.NewNotice(code)}
}
func refused(r row) row { r.Refused = true; return r }

func statusCall(id string) ports.ToolCall {
	return ports.ToolCall{ID: id, Name: "schedule_status", Args: map[string]string{"schedule-name": "daily"}}
}

// thinkingAnswer is an answer of the current models: a thinking block, text,
// a second thinking block and two tool calls.
func thinkingAnswer() *ports.TurnResult {
	r := answer("Let me check.", statusCall("c1"), statusCall("c2"))
	r.Blocks = append([]domain.Content{domain.ThinkingContent{Signature: "sig-1"}}, r.Blocks...)
	r.Blocks = append(r.Blocks[:2], append([]domain.Content{domain.ThinkingContent{Signature: "sig-2"}}, r.Blocks[2:]...)...)
	return r
}

func refusal(category string) *ports.TurnResult {
	return &ports.TurnResult{StopReason: ports.StopRefusal, RefusalCategory: category, Model: "claude-opus-5-5"}
}

// Each block of an answer is stored as its own row, in the answer's order,
// thinking blocks included; the answer's tool results follow all its calls;
// and the next request carries the rows unchanged, in the same place.
func TestSession_StoresThinkingRowsInOrderAndSendsThemBack(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{thinkingAnswer(), answer("All good.")}}
	repo := repositorytest.NewFakeThreadRepository()
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, map[string]ports.ToolDef{"schedule_status": statusDef}, "", nil)

	s.Enqueue("how is daily?")
	waitFor(t, sink, "final:All good.")

	want := []row{user("how is daily?"), thought("sig-1"), said("Let me check."), thought("sig-2"), called("c1"), called("c2"), answered("c1"), answered("c2")}
	assert.Equal(t, append(want, said("All good.")), rows(t, repo, s.ThreadID()))
	require.Len(t, provider.calls, 2)
	assert.Equal(t, want, sent(provider.calls[1].Messages))
}

// Every request lets an answer use 16,000 tokens.
func TestSession_AnAnswerMayUse16000Tokens(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{answer("Hi.")}}
	s, sink := answerSession(t, repositorytest.NewFakeThreadRepository(), provider, &fakeExecutor{}, nil, "", nil)

	s.Enqueue("hello")
	waitFor(t, sink, "final:Hi.")

	assert.Equal(t, 16000, provider.calls[0].MaxTokens)
}

// A Model refusal stores a model_refusal notice and nothing of the refused
// answer, marks the turn's question, and shows the notice; the next message
// is answered with the refused turn and the notice left out of the request.
func TestSession_ARefusalStoresANoticeAndLeavesTheTurnOutOfLaterRequests(t *testing.T) {
	provider := &scriptedProvider{
		results: []*ports.TurnResult{answer("Hello."), refusal("cyber"), answer("Sure.")},
		deltas:  map[int][]string{1: {"Here is how "}},
	}
	repo := repositorytest.NewFakeThreadRepository()
	metrics := &recordingMetrics{}
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, nil, "", metrics)

	s.Enqueue("hi")
	waitFor(t, sink, "final:Hello.")
	s.Enqueue("a refused question")
	waitFor(t, sink, "notice:model_refusal")
	s.Enqueue("another question")
	waitFor(t, sink, "final:Sure.")

	assert.Equal(t, []row{
		user("hi"), said("Hello."),
		refused(user("a refused question")), noticed(domain.NoticeModelRefusal),
		user("another question"), said("Sure."),
	}, rows(t, repo, s.ThreadID()))
	require.Len(t, provider.calls, 3)
	assert.Equal(t, []row{user("hi"), said("Hello."), user("another question")}, sent(provider.calls[2].Messages))
	assert.NotContains(t, sink.snapshot(), "final:Here is how ", "a refused turn sends no answer text")
	events := sink.snapshot()
	assert.Equal(t, indexOf(events, "notice:model_refusal")+1, indexOf(events, "final:"), "an empty final follows the notice, so a client that does not know notices ends the turn: %v", events)
	assert.Equal(t, []string{
		"claude-opus-5-5/end_turn/none", "claude-opus-5-5/refusal/cyber", "claude-opus-5-5/end_turn/none",
	}, metrics.snapshot())
}

// A refusal after a tool call marks the tool call, its result and the
// thinking rows of the turn too, and none of them is sent again.
func TestSession_ARefusalAfterAToolCallMarksTheWholeTurn(t *testing.T) {
	first := answer("", statusCall("c1"))
	first.Blocks = append([]domain.Content{domain.ThinkingContent{Signature: "sig-1"}}, first.Blocks...)
	provider := &scriptedProvider{results: []*ports.TurnResult{first, refusal(ports.RefusalNone), answer("Sure.")}}
	repo := repositorytest.NewFakeThreadRepository()
	exec := &fakeExecutor{}
	s, sink := answerSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_status": statusDef}, "", nil)

	s.Enqueue("a question")
	waitFor(t, sink, "notice:model_refusal")
	s.Enqueue("next")
	waitFor(t, sink, "final:Sure.")

	assert.Equal(t, []row{
		refused(user("a question")), refused(thought("sig-1")), refused(called("c1")), refused(answered("c1")),
		noticed(domain.NoticeModelRefusal),
		user("next"), said("Sure."),
	}, rows(t, repo, s.ThreadID()))
	assert.Equal(t, []row{user("next")}, sent(provider.calls[2].Messages))
	assert.Len(t, exec.calls, 1, "the tool call that ran before the refusal is not run again")
}

// appendingProvider appends a question to the thread while its request is
// in flight, as a second connection to the thread would, then refuses.
type appendingProvider struct {
	repo     *repositorytest.FakeThreadRepository
	threadID func() uuid.UUID
}

func (p *appendingProvider) StreamTurn(ctx context.Context, _ ports.TurnRequest, _ func(string)) (*ports.TurnResult, error) {
	if _, err := p.repo.AppendMessage(ctx, p.threadID(), domain.RoleUser, domain.TextContent{Text: "from another tab"}); err != nil {
		return nil, err
	}
	return refusal("cyber"), nil
}

// A refusal marks only the rows the refused request read: a question another
// connection appended while the request was in flight stays unmarked.
func TestSession_ARefusalMarksOnlyTheRowsTheRefusedRequestRead(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	var s *Session
	provider := &appendingProvider{repo: repo, threadID: func() uuid.UUID { return s.ThreadID() }}
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, nil, "", nil)

	s.Enqueue("a refused question")
	waitFor(t, sink, "notice:model_refusal")

	assert.Equal(t, []row{
		refused(user("a refused question")), user("from another tab"), noticed(domain.NoticeModelRefusal),
	}, rows(t, repo, s.ThreadID()))
}

// appendingExecutor appends a question to the thread while it runs a call, as
// a second connection to the thread would.
type appendingExecutor struct {
	repo     *repositorytest.FakeThreadRepository
	threadID func() uuid.UUID
}

func (e *appendingExecutor) Execute(ctx context.Context, _ string, _ uuid.UUID, _ ports.ToolCall) ports.ToolResult {
	if _, err := e.repo.AppendMessage(ctx, e.threadID(), domain.RoleUser, domain.TextContent{Text: "from another tab"}); err != nil {
		return ports.ToolResult{Output: err.Error(), IsError: true}
	}
	return ports.ToolResult{Output: `{"ok":true}`}
}

// A refusal marks the rows its turn wrote, from the turn's question on: a
// question another connection appended in the middle of the turn stays
// unmarked, and the turn's rows after it are marked.
func TestSession_ARefusalMarksTheRowsItsTurnWroteAroundAnotherConnectionsQuestion(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	var s *Session
	exec := &appendingExecutor{repo: repo, threadID: func() uuid.UUID { return s.ThreadID() }}
	provider := &scriptedProvider{results: []*ports.TurnResult{answer("", statusCall("c1")), refusal("cyber")}}
	s, sink := answerSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_status": statusDef}, "", nil)

	s.Enqueue("a refused question")
	waitFor(t, sink, "notice:model_refusal")

	assert.Equal(t, []row{
		refused(user("a refused question")), refused(called("c1")), user("from another tab"), refused(answered("c1")),
		noticed(domain.NoticeModelRefusal),
	}, rows(t, repo, s.ThreadID()))
}

// A cut-off answer is stored as it came, followed by a cut_off notice shown
// after the answer; the notice is never sent to the model.
func TestSession_ACutOffAnswerIsStoredWithACutOffNotice(t *testing.T) {
	cut := answer("The long list starts here")
	cut.Blocks = append([]domain.Content{domain.ThinkingContent{Signature: "sig-1"}}, cut.Blocks...)
	cut.StopReason = ports.StopMaxTokens
	provider := &scriptedProvider{results: []*ports.TurnResult{cut, answer("Sure.")}}
	repo := repositorytest.NewFakeThreadRepository()
	metrics := &recordingMetrics{}
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, nil, "", metrics)

	s.Enqueue("list everything")
	waitFor(t, sink, "notice:cut_off")
	s.Enqueue("go on")
	waitFor(t, sink, "final:Sure.")

	want := []row{user("list everything"), thought("sig-1"), said("The long list starts here")}
	assert.Equal(t, append(append(want, noticed(domain.NoticeCutOff)), user("go on"), said("Sure.")), rows(t, repo, s.ThreadID()))
	assert.Equal(t, append(want, user("go on")), sent(provider.calls[1].Messages))
	events := sink.snapshot()
	assert.Less(t, indexOf(events, "final:The long list starts here"), indexOf(events, "notice:cut_off"), "the notice follows the answer: %v", events)
	assert.Equal(t, "claude-opus-5-5/max_tokens/none", metrics.snapshot()[0])
}

// A cut-off answer's tool calls are stored as they came, each with a result
// saying it did not run: the answer stopped before the model could act on
// their results.
func TestSession_ACutOffAnswerRunsNoToolCall(t *testing.T) {
	cut := answer("Checking", statusCall("c1"))
	cut.StopReason = ports.StopMaxTokens
	provider := &scriptedProvider{results: []*ports.TurnResult{cut}}
	repo := repositorytest.NewFakeThreadRepository()
	exec := &fakeExecutor{}
	s, sink := answerSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_status": statusDef}, "", nil)

	s.Enqueue("how is daily?")
	waitFor(t, sink, "notice:cut_off")

	assert.Empty(t, exec.calls)
	assert.Equal(t, []row{
		user("how is daily?"), said("Checking"), called("c1"),
		{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: "c1", Output: cutOffOutput, IsError: true}},
		noticed(domain.NoticeCutOff),
	}, rows(t, repo, s.ThreadID()))
}

// A cut-off answer that holds no text and no tool call, only thinking, stores
// nothing but its notice.
func TestSession_ACutOffAnswerOfOnlyThinkingStoresOnlyItsNotice(t *testing.T) {
	cut := &ports.TurnResult{
		Blocks:     []domain.Content{domain.ThinkingContent{Signature: "sig-1"}},
		StopReason: ports.StopMaxTokens, RefusalCategory: ports.RefusalNone, Model: "claude-opus-5-5",
	}
	provider := &scriptedProvider{results: []*ports.TurnResult{cut}}
	repo := repositorytest.NewFakeThreadRepository()
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, nil, "", nil)

	s.Enqueue("think hard")
	waitFor(t, sink, "notice:cut_off")

	assert.Equal(t, []row{user("think hard"), noticed(domain.NoticeCutOff)}, rows(t, repo, s.ThreadID()))
}

func indexOf(events []string, want string) int {
	for i, e := range events {
		if e == want {
			return i
		}
	}
	return -1
}

// interruptingExecutor interrupts its session while it runs the first call,
// and answers every call it runs.
type interruptingExecutor struct {
	mu        sync.Mutex
	session   *Session
	calls     []ports.ToolCall
	interrupt sync.Once
}

func (e *interruptingExecutor) Execute(ctx context.Context, _ string, _ uuid.UUID, c ports.ToolCall) ports.ToolResult {
	e.mu.Lock()
	e.calls = append(e.calls, c)
	s := e.session
	e.mu.Unlock()
	e.interrupt.Do(func() {
		s.Interrupt()
		<-ctx.Done()
	})
	return ports.ToolResult{Output: `{"ok":true}`}
}

// An interrupt while the first of two tool calls runs ends the turn; the call
// that did not run gets an interrupted result, so every tool call of the
// thread keeps its result.
func TestSession_AnInterruptGivesTheCallsNotRunAnInterruptedResult(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{answer("", statusCall("c1"), statusCall("c2"))}}
	repo := repositorytest.NewFakeThreadRepository()
	exec := &interruptingExecutor{}
	s, sink := answerSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_status": statusDef}, "", nil)
	exec.mu.Lock()
	exec.session = s
	exec.mu.Unlock()

	s.Enqueue("how is daily?")
	waitFor(t, sink, "final:")

	assert.Equal(t, []row{
		user("how is daily?"), called("c1"), called("c2"), answered("c1"),
		{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: "c2", Output: interruptedOutput, IsError: true}},
	}, rows(t, repo, s.ThreadID()))
	assert.Len(t, exec.calls, 1)
}

// A confirmation resumed after a reconnect runs the approved call, then the
// answer's other calls that have no result yet, before the model is called.
func TestSession_AResumedApprovalRunsTheAnswersRemainingCalls(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	ctx := context.Background()
	thread, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleUser, domain.TextContent{Text: "run daily and check it"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleThinking, domain.ThinkingContent{Signature: "sig-1"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleToolCall, domain.ToolCallContent{CallID: "c1", Tool: "schedule_run", Args: map[string]string{"schedule-name": "daily"}})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleToolCall, domain.ToolCallContent{CallID: "c2", Tool: "schedule_status", Args: map[string]string{"schedule-name": "daily"}})
	require.NoError(t, err)
	action := &domain.PendingAction{
		ID: uuid.New(), ThreadID: thread.ID, Tool: "schedule_run", Args: map[string]string{"schedule-name": "daily"},
		Summary: "Run `continuo schedule run daily`?", Status: domain.ActionPending,
		CreatedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute),
	}
	require.NoError(t, repo.CreatePendingAction(ctx, action))

	provider := &scriptedProvider{results: []*ports.TurnResult{answer("Started and checked.")}}
	exec := &fakeExecutor{}
	defs := map[string]ports.ToolDef{"schedule_run": scheduleRunDef, "schedule_status": statusDef}
	s, sink := answerSession(t, repo, provider, exec, defs, thread.ID.String(), nil)
	waitFor(t, sink, "confirm:Run `continuo schedule run daily`?")
	s.Confirm(action.ID, true)
	waitFor(t, sink, "final:Started and checked.")

	require.Len(t, exec.calls, 2)
	assert.Equal(t, "c1", exec.calls[0].ID)
	assert.Equal(t, "c2", exec.calls[1].ID)
	got := sent(provider.calls[0].Messages)
	require.Len(t, got, 6)
	assert.Equal(t, []domain.Role{domain.RoleUser, domain.RoleThinking, domain.RoleToolCall, domain.RoleToolCall, domain.RoleToolResult, domain.RoleToolResult},
		[]domain.Role{got[0].Role, got[1].Role, got[2].Role, got[3].Role, got[4].Role, got[5].Role})
}

// A refusal in a turn resumed after a reconnect marks the suspended turn's
// rows, from its question on, and the result stored on resume.
func TestSession_ARefusalInAResumedTurnMarksTheWholeTurn(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	ctx := context.Background()
	thread, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleUser, domain.TextContent{Text: "earlier"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleAssistant, domain.TextContent{Text: "done"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleUser, domain.TextContent{Text: "run daily"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleToolCall, domain.ToolCallContent{CallID: "c1", Tool: "schedule_run", Args: map[string]string{"schedule-name": "daily"}})
	require.NoError(t, err)
	action := &domain.PendingAction{
		ID: uuid.New(), ThreadID: thread.ID, Tool: "schedule_run", Args: map[string]string{"schedule-name": "daily"},
		Summary: "Run `continuo schedule run daily`?", Status: domain.ActionPending,
		CreatedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute),
	}
	require.NoError(t, repo.CreatePendingAction(ctx, action))

	provider := &scriptedProvider{results: []*ports.TurnResult{refusal("cyber")}}
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, map[string]ports.ToolDef{"schedule_run": scheduleRunDef}, thread.ID.String(), nil)
	waitFor(t, sink, "confirm:Run `continuo schedule run daily`?")
	s.Confirm(action.ID, true)
	waitFor(t, sink, "notice:model_refusal")

	got := rows(t, repo, thread.ID)
	require.Len(t, got, 6)
	var marks []bool
	for _, r := range got {
		marks = append(marks, r.Refused)
	}
	assert.Equal(t, []bool{false, false, true, true, true, false}, marks)
}

// A notice is never in a request, and a resumed thread replays its notices
// to the person.
func TestSession_NoticesAreReplayedButNeverSent(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	ctx := context.Background()
	thread, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleUser, domain.TextContent{Text: "list"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleAssistant, domain.TextContent{Text: "a, b"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleNotice, domain.NewNotice(domain.NoticeCutOff))
	require.NoError(t, err)

	provider := &scriptedProvider{results: []*ports.TurnResult{answer("c")}}
	s, sink := answerSession(t, repo, provider, &fakeExecutor{}, nil, thread.ID.String(), nil)
	assert.Contains(t, sink.snapshot(), "history")
	s.Enqueue("go on")
	waitFor(t, sink, "final:c")

	assert.Equal(t, []row{user("list"), said("a, b"), user("go on")}, sent(provider.calls[0].Messages))
}
