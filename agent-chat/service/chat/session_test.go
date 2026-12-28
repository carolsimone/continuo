package chat

import (
	"context"
	"fmt"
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

// allowAllLimiter is a ports.RateLimiter that never throttles, used where a
// test exercises session behaviour unrelated to rate limiting.
type allowAllLimiter struct{}

func (allowAllLimiter) Allow(context.Context, string) (bool, error) { return true, nil }

// scriptedProvider answers each call with the next of its results, streaming
// the answer's text blocks, or the deltas given for that call when there are
// any (a refused answer streams text it keeps no block of).
type scriptedProvider struct {
	mu      sync.Mutex
	results []*ports.TurnResult
	deltas  map[int][]string
	calls   []ports.TurnRequest
}

func (p *scriptedProvider) StreamTurn(_ context.Context, req ports.TurnRequest, onDelta func(string)) (*ports.TurnResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	call := len(p.calls)
	p.calls = append(p.calls, req)
	if len(p.results) == 0 {
		return nil, fmt.Errorf("provider script exhausted")
	}
	r := p.results[0]
	p.results = p.results[1:]
	if d, ok := p.deltas[call]; ok {
		for _, t := range d {
			onDelta(t)
		}
		return r, nil
	}
	streamText(r, onDelta)
	return r, nil
}

// streamText streams each text block of r.
func streamText(r *ports.TurnResult, onDelta func(string)) {
	for _, b := range r.Blocks {
		if t, ok := b.(domain.TextContent); ok && t.Text != "" {
			onDelta(t.Text)
		}
	}
}

// answer is a scripted answer of claude-opus-5-5: its text block when text is
// not empty, then a block per tool call, ending with tool_use when it calls a
// tool and end_turn otherwise.
func answer(text string, calls ...ports.ToolCall) *ports.TurnResult {
	r := &ports.TurnResult{StopReason: ports.StopEndTurn, RefusalCategory: ports.RefusalNone, Model: "claude-opus-5-5"}
	if text != "" {
		r.Blocks = append(r.Blocks, domain.TextContent{Text: text})
	}
	for _, c := range calls {
		r.Blocks = append(r.Blocks, domain.ToolCallContent{CallID: c.ID, Tool: c.Name, Args: c.Args})
		r.StopReason = ports.StopToolUse
	}
	return r
}

// withUsage sets the usage of r.
func withUsage(r *ports.TurnResult, u ports.Usage) *ports.TurnResult {
	r.Usage = u
	return r
}

type fakeExecutor struct {
	mu    sync.Mutex
	calls []ports.ToolCall
}

func (e *fakeExecutor) Execute(_ context.Context, _ string, _ uuid.UUID, c ports.ToolCall) ports.ToolResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, c)
	return ports.ToolResult{Output: `{"ok":true}`}
}

type fakeCatalog struct{ defs map[string]ports.ToolDef }

func (c *fakeCatalog) Tools() []ports.ToolDef {
	var out []ports.ToolDef
	for _, d := range c.defs {
		out = append(out, d)
	}
	return out
}
func (c *fakeCatalog) Lookup(n string) (ports.ToolDef, bool) { d, ok := c.defs[n]; return d, ok }

type recordingSink struct {
	mu         sync.Mutex
	events     []string
	replayed   []ReplayedMessage
	confirmIDs chan uuid.UUID
}

func newSink() *recordingSink { return &recordingSink{confirmIDs: make(chan uuid.UUID, 4)} }
func (s *recordingSink) add(e string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
}
func (s *recordingSink) Thread(uuid.UUID) { s.add("thread") }
func (s *recordingSink) History(msgs []ReplayedMessage) {
	s.replayed = msgs
	s.add("history")
}
func (s *recordingSink) Tool(cmd string)      { s.add("tool:" + cmd) }
func (s *recordingSink) Text(t string)        { s.add("text:" + t) }
func (s *recordingSink) Final(t string)       { s.add("final:" + t) }
func (s *recordingSink) Error(code, _ string) { s.add("error:" + code) }
func (s *recordingSink) Notice(n domain.NoticeContent) {
	s.add("notice:" + string(n.Code))
}
func (s *recordingSink) ConfirmRequest(id uuid.UUID, sum string) {
	s.add("confirm:" + sum)
	s.confirmIDs <- id
}
func (s *recordingSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.events...)
}

func waitFor(t *testing.T, sink *recordingSink, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, e := range sink.snapshot() {
			if e == want {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("event %q never emitted; got %v", want, sink.snapshot())
}

// waitForConfirmID returns the ID of the next confirmation the session asks for.
func waitForConfirmID(t *testing.T, sink *recordingSink) uuid.UUID {
	t.Helper()
	select {
	case id := <-sink.confirmIDs:
		return id
	case <-time.After(2 * time.Second):
		t.Fatalf("no confirmation was asked for; got %v", sink.snapshot())
		return uuid.Nil
	}
}

func newTestSession(t *testing.T, provider *scriptedProvider, exec *fakeExecutor, defs map[string]ports.ToolDef) (*Session, *recordingSink, *repositorytest.FakeThreadRepository) {
	repo := repositorytest.NewFakeThreadRepository()
	s, sink := startSession(t, repo, provider, exec, defs, "", 50*time.Millisecond)
	return s, sink, repo
}

// startSession builds and runs a session over the given repo, resuming threadID
// when non-empty, with the given confirmation TTL.
func startSession(t *testing.T, repo *repositorytest.FakeThreadRepository, provider *scriptedProvider, exec *fakeExecutor, defs map[string]ports.ToolDef, threadID string, ttl time.Duration) (*Session, *recordingSink) {
	sink := newSink()
	s, err := NewSession(context.Background(), Deps{
		Provider: provider, Catalog: &fakeCatalog{defs: defs}, Executor: exec, Repo: repo,
		Limiter: allowAllLimiter{},
		Cfg: Config{
			SystemPrompt: "sys", MaxIterations: 5, MaxTurnTokens: 100000,
			WindowTokens: 100000, ConfirmTTL: ttl,
			CLIName: "continuo",
		},
	}, "alice", threadID, sink)
	require.NoError(t, err)
	go s.Run(context.Background())
	t.Cleanup(s.Close)
	return s, sink
}

// seedDanglingConfirm pre-populates repo with a thread whose last turn left a
// mutating tool call awaiting approval — a user message, the persisted tool call
// with no result, and a still-pending (non-expired) pending_actions row. This is
// the exact state left behind when a client disconnects mid-confirmation.
func seedDanglingConfirm(t *testing.T, repo *repositorytest.FakeThreadRepository) (threadID uuid.UUID, actionID uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	thread, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleUser, domain.TextContent{Text: "run daily"})
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleToolCall, domain.ToolCallContent{CallID: "c1", Tool: "schedule_run", Args: map[string]string{"schedule-name": "daily"}})
	require.NoError(t, err)
	action := &domain.PendingAction{
		ID: uuid.New(), ThreadID: thread.ID, Tool: "schedule_run",
		Args: map[string]string{"schedule-name": "daily"}, Summary: "Run `continuo schedule run daily`?",
		Status: domain.ActionPending, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute),
	}
	require.NoError(t, repo.CreatePendingAction(ctx, action))
	return thread.ID, action.ID
}

var statusDef = ports.ToolDef{
	Name: "schedule_status", CLIPath: []string{"schedule", "status"},
	Params: []ports.ToolParam{{Name: "schedule-name", Required: true}}, ParamOrder: []string{"schedule-name"},
}
var scheduleRunDef = ports.ToolDef{
	Name: "schedule_run", Mutating: true, CLIPath: []string{"schedule", "run"},
	Params: []ports.ToolParam{{Name: "schedule-name", Required: true}}, ParamOrder: []string{"schedule-name"},
}
var fullRefreshDef = ports.ToolDef{
	Name: "node_full-refresh", Mutating: true, CLIPath: []string{"node", "full-refresh"},
	Params: []ports.ToolParam{
		{Name: "project", Required: true}, {Name: "schema", Required: true}, {Name: "table", Required: true},
		{Name: "source-run-id"}, {Name: "acknowledge", Flag: true, Repeated: true},
	},
	ParamOrder: []string{"project", "schema", "table", "source-run-id"},
}

func TestSession_ReadToolLoopEndsInFinal(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{
		answer("", []ports.ToolCall{{ID: "c1", Name: "schedule_status", Args: map[string]string{"schedule-name": "daily"}}}...),
		answer("All good."),
	}}
	exec := &fakeExecutor{}
	s, sink, repo := newTestSession(t, provider, exec, map[string]ports.ToolDef{"schedule_status": statusDef})

	s.Enqueue("how is daily?")
	waitFor(t, sink, "final:All good.")

	assert.Contains(t, sink.snapshot(), "tool:continuo schedule status daily")
	require.Len(t, exec.calls, 1)
	msgs, _ := repo.ListMessages(context.Background(), s.ThreadID())
	roles := []domain.Role{}
	for _, m := range msgs {
		roles = append(roles, m.Role)
	}
	assert.Equal(t, []domain.Role{domain.RoleUser, domain.RoleToolCall, domain.RoleToolResult, domain.RoleAssistant}, roles)
}

func TestSession_MutatingToolWaitsForApproval(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{
		answer("", []ports.ToolCall{{ID: "c1", Name: "schedule_run", Args: map[string]string{"schedule-name": "daily"}}}...),
		answer("Started."),
	}}
	exec := &fakeExecutor{}
	s, sink, _ := newTestSession(t, provider, exec, map[string]ports.ToolDef{"schedule_run": scheduleRunDef})

	s.Enqueue("run daily")
	id := waitForConfirmID(t, sink)
	assert.Empty(t, exec.calls)
	s.Confirm(id, true)
	waitFor(t, sink, "final:Started.")
	require.Len(t, exec.calls, 1)
}

func TestSession_DenialFeedsRefusalToModel(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{
		answer("", []ports.ToolCall{{ID: "c1", Name: "schedule_run", Args: map[string]string{"schedule-name": "daily"}}}...),
		answer("Understood, not starting it."),
	}}
	exec := &fakeExecutor{}
	s, sink, _ := newTestSession(t, provider, exec, map[string]ports.ToolDef{"schedule_run": scheduleRunDef})

	s.Enqueue("run daily")
	id := waitForConfirmID(t, sink)
	s.Confirm(id, false)
	waitFor(t, sink, "final:Understood, not starting it.")
	assert.Empty(t, exec.calls)
}

func TestSession_ConfirmExpiryCountsAsDenial(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{
		answer("", []ports.ToolCall{{ID: "c1", Name: "schedule_run", Args: map[string]string{"schedule-name": "daily"}}}...),
		answer("Request expired."),
	}}
	exec := &fakeExecutor{}
	s, sink, _ := newTestSession(t, provider, exec, map[string]ports.ToolDef{"schedule_run": scheduleRunDef})

	s.Enqueue("run daily")
	waitForConfirmID(t, sink)
	waitFor(t, sink, "final:Request expired.")
	assert.Empty(t, exec.calls)
}

func TestSession_IterationCapEmitsError(t *testing.T) {
	loop := answer("", []ports.ToolCall{{ID: "c", Name: "schedule_status", Args: map[string]string{"schedule-name": "d"}}}...)
	provider := &scriptedProvider{results: []*ports.TurnResult{loop, loop, loop, loop, loop, loop}}
	s, sink, _ := newTestSession(t, provider, &fakeExecutor{}, map[string]ports.ToolDef{"schedule_status": statusDef})

	s.Enqueue("loop forever")
	waitFor(t, sink, "error:iteration_limit")
	_ = s
}

func TestSession_QueuedMessagesAnswerInOrder(t *testing.T) {
	provider := &scriptedProvider{results: []*ports.TurnResult{answer("first"), answer("second")}}
	s, sink, _ := newTestSession(t, provider, &fakeExecutor{}, nil)

	s.Enqueue("q1")
	s.Enqueue("q2")
	waitFor(t, sink, "final:second")
	events := sink.snapshot()
	i1, i2 := -1, -1
	for i, e := range events {
		if e == "final:first" {
			i1 = i
		}
		if e == "final:second" {
			i2 = i
		}
	}
	assert.True(t, i1 >= 0 && i2 > i1, "answers must arrive in order: %v", events)
}

// partialThenErrorProvider is a scripted provider whose first call streams a
// delta and then returns an error, simulating a partial-stream failure.
type partialThenErrorProvider struct {
	mu      sync.Mutex
	calls   int
	results []*ports.TurnResult // fallback results for calls after the first
}

func (p *partialThenErrorProvider) StreamTurn(_ context.Context, req ports.TurnRequest, onDelta func(string)) (*ports.TurnResult, error) {
	p.mu.Lock()
	call := p.calls
	p.calls++
	p.mu.Unlock()

	if call == 0 {
		// First call: emit a delta then fail.
		onDelta("partial")
		return nil, fmt.Errorf("transient network error")
	}
	// Subsequent calls: return the next scripted result.
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.results) == 0 {
		return nil, fmt.Errorf("provider script exhausted")
	}
	r := p.results[0]
	p.results = p.results[1:]
	streamText(r, onDelta)
	return r, nil
}

func TestSession_NoRetryAfterPartialStream(t *testing.T) {
	// The provider streams "partial" then fails on the first call. Because a
	// delta was already emitted, the session must NOT retry (which would
	// duplicate "partial") and must emit an error event instead.
	provider := &partialThenErrorProvider{
		results: []*ports.TurnResult{answer("should not appear")},
	}
	repo := repositorytest.NewFakeThreadRepository()
	sink := newSink()
	s, err := NewSession(context.Background(), Deps{
		Provider: provider, Catalog: &fakeCatalog{defs: nil}, Executor: &fakeExecutor{}, Repo: repo,
		Limiter: allowAllLimiter{},
		Cfg: Config{
			SystemPrompt: "sys", MaxIterations: 5, MaxTurnTokens: 100000,
			WindowTokens: 100000, ConfirmTTL: 50 * time.Millisecond,
			CLIName: "continuo",
		},
	}, "alice", "", sink)
	require.NoError(t, err)
	go s.Run(context.Background())
	t.Cleanup(s.Close)

	s.Enqueue("hello")
	// Must get an error event (no retry took place).
	waitFor(t, sink, "error:provider_unavailable")

	// "partial" must appear exactly once — the retry must not have doubled it.
	count := 0
	for _, e := range sink.snapshot() {
		if e == "text:partial" {
			count++
		}
	}
	assert.Equal(t, 1, count, "streamed delta must appear exactly once, got events: %v", sink.snapshot())

	// "should not appear" must never have been streamed.
	for _, e := range sink.snapshot() {
		assert.NotEqual(t, "text:should not appear", e, "retry must not have fired: %v", sink.snapshot())
	}

	// Provider was only called once (no retry).
	provider.mu.Lock()
	calls := provider.calls
	provider.mu.Unlock()
	assert.Equal(t, 1, calls, "provider must be called exactly once when a delta was streamed")
}

func TestSession_RunStopsOnContextCancel(t *testing.T) {
	// Run(ctx) must return when the provided ctx is cancelled, not just when
	// Close() is called. This prevents goroutine leaks per connection.
	provider := &scriptedProvider{}
	repo := repositorytest.NewFakeThreadRepository()
	sink := newSink()
	s, err := NewSession(context.Background(), Deps{
		Provider: provider, Catalog: &fakeCatalog{defs: nil}, Executor: &fakeExecutor{}, Repo: repo,
		Limiter: allowAllLimiter{},
		Cfg: Config{
			SystemPrompt: "sys", MaxIterations: 5, MaxTurnTokens: 100000,
			WindowTokens: 100000, ConfirmTTL: 50 * time.Millisecond,
		},
	}, "bob", "", sink)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.Run(ctx)
	}()

	// Cancel the external context and expect Run to return within 1 s.
	cancel()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		// Run returned as expected.
	case <-time.After(1 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
	// Close should still work (idempotent).
	s.Close()
}

// blockingProvider blocks inside StreamTurn until the turn context is cancelled.
type blockingProvider struct {
	inFlight chan struct{} // closed when StreamTurn is entered
}

func (p *blockingProvider) StreamTurn(ctx context.Context, _ ports.TurnRequest, _ func(string)) (*ports.TurnResult, error) {
	close(p.inFlight)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestSession_InterruptCancelsInFlightTurn(t *testing.T) {
	// A blocking provider parks inside StreamTurn. Calling Interrupt() must
	// cancel the turn context, causing the provider to return, and the session
	// must emit a final:"" (empty final) event.
	provider := &blockingProvider{inFlight: make(chan struct{})}
	repo := repositorytest.NewFakeThreadRepository()
	sink := newSink()
	s, err := NewSession(context.Background(), Deps{
		Provider: provider, Catalog: &fakeCatalog{defs: nil}, Executor: &fakeExecutor{}, Repo: repo,
		Limiter: allowAllLimiter{},
		Cfg: Config{
			SystemPrompt: "sys", MaxIterations: 5, MaxTurnTokens: 100000,
			WindowTokens: 100000, ConfirmTTL: 50 * time.Millisecond,
		},
	}, "carol", "", sink)
	require.NoError(t, err)
	go s.Run(context.Background())
	t.Cleanup(s.Close)

	s.Enqueue("block me")

	// Wait until the provider is in-flight.
	select {
	case <-provider.inFlight:
	case <-time.After(2 * time.Second):
		t.Fatal("provider never entered StreamTurn")
	}

	s.Interrupt()

	// The turn must end with a final:"" event.
	waitFor(t, sink, "final:")
}

func TestSession_ResumeApprovalRunsToolAndContinues(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	threadID, actionID := seedDanglingConfirm(t, repo)
	// On continuation (after the tool runs) the provider produces the final text.
	provider := &scriptedProvider{results: []*ports.TurnResult{answer("Started.")}}
	exec := &fakeExecutor{}
	s, sink := startSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_run": scheduleRunDef}, threadID.String(), 5*time.Minute)

	// Resume re-offers the pending confirmation after replaying history.
	id := waitForConfirmID(t, sink)
	assert.Equal(t, actionID, id, "the resumed confirmation must reference the persisted action")
	assert.Contains(t, sink.snapshot(), "history")
	assert.Empty(t, exec.calls, "the tool must not run before approval")

	// Approving out-of-turn runs the tool and continues the turn.
	s.Confirm(id, true)
	waitFor(t, sink, "final:Started.")
	require.Len(t, exec.calls, 1)
	assert.Equal(t, "schedule_run", exec.calls[0].Name)

	assert.Equal(t, domain.ActionApproved, repo.Action(actionID).Status)

	// A tool result for the dangling call (c1) must now be persisted.
	msgs, _ := repo.ListMessages(context.Background(), threadID)
	var sawResult bool
	for _, m := range msgs {
		if m.Role != domain.RoleToolResult {
			continue
		}
		rc, ok := m.Content.(domain.ToolResultContent)
		require.True(t, ok, "tool_result content must be a domain.ToolResultContent")
		if rc.CallID == "c1" {
			sawResult = true
		}
	}
	assert.True(t, sawResult, "the resumed tool call must get a persisted result")
}

func TestSession_ResumeDenialRecordsRefusalAndContinues(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	threadID, actionID := seedDanglingConfirm(t, repo)
	provider := &scriptedProvider{results: []*ports.TurnResult{answer("Understood, not starting it.")}}
	exec := &fakeExecutor{}
	s, sink := startSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_run": scheduleRunDef}, threadID.String(), 5*time.Minute)

	id := waitForConfirmID(t, sink)
	require.Equal(t, actionID, id)

	s.Confirm(id, false)
	waitFor(t, sink, "final:Understood, not starting it.")
	assert.Empty(t, exec.calls, "a denied tool must not run on resume")
	assert.Equal(t, domain.ActionDenied, repo.Action(actionID).Status)
}

// A thread opened again shows a tool call as the live call showed it, its
// arguments and flags included.
func TestSession_AReopenedThreadReplaysTheCommandOfTheLiveCall(t *testing.T) {
	const command = "continuo node full-refresh finance raw customers --acknowledge bi.churn"
	defs := map[string]ports.ToolDef{"node_full-refresh": fullRefreshDef}
	provider := &scriptedProvider{results: []*ports.TurnResult{
		answer("", ports.ToolCall{ID: "c1", Name: "node_full-refresh", Args: map[string]string{
			"project": "finance", "schema": "raw", "table": "customers", "acknowledge": `["bi.churn"]`,
		}}),
		answer("Started."),
	}}
	repo := repositorytest.NewFakeThreadRepository()
	live, liveSink := startSession(t, repo, provider, &fakeExecutor{}, defs, "", time.Minute)
	live.Enqueue("refresh customers")
	live.Confirm(waitForConfirmID(t, liveSink), true)
	waitFor(t, liveSink, "final:Started.")
	assert.Subset(t, liveSink.snapshot(), []string{"confirm:Run `" + command + "`?", "tool:" + command})
	live.Close()

	_, sink := startSession(t, repo, &scriptedProvider{}, &fakeExecutor{}, defs, live.ThreadID().String(), time.Minute)

	var shown []string
	for _, m := range sink.replayed {
		shown = append(shown, m.Command)
	}
	assert.Equal(t, []string{"", command, "", ""}, shown, "the question, the call, its result and the answer")
}

// A stored call of a tool the catalog no longer has is shown by its name.
func TestSession_AReopenedThreadReplaysTheNameOfAToolTheCatalogDoesNotHave(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	ctx := context.Background()
	thread, err := repo.CreateThread(ctx, "alice")
	require.NoError(t, err)
	_, err = repo.AppendMessage(ctx, thread.ID, domain.RoleToolCall,
		domain.ToolCallContent{CallID: "c1", Tool: "node_forget", Args: map[string]string{"table": "orders"}})
	require.NoError(t, err)

	_, sink := startSession(t, repo, &scriptedProvider{}, &fakeExecutor{}, map[string]ports.ToolDef{"schedule_status": statusDef}, thread.ID.String(), time.Minute)

	require.Len(t, sink.replayed, 1)
	assert.Equal(t, "node_forget", sink.replayed[0].Command)
}

func TestSession_DisconnectLeavesPendingActionResumable(t *testing.T) {
	repo := repositorytest.NewFakeThreadRepository()
	provider := &scriptedProvider{results: []*ports.TurnResult{
		answer("", []ports.ToolCall{{ID: "c1", Name: "schedule_run", Args: map[string]string{"schedule-name": "daily"}}}...),
	}}
	exec := &fakeExecutor{}
	// Long TTL so the confirmation does not time out before the disconnect.
	s, sink := startSession(t, repo, provider, exec, map[string]ports.ToolDef{"schedule_run": scheduleRunDef}, "", 5*time.Minute)

	s.Enqueue("run daily")
	actionID := waitForConfirmID(t, sink)

	// Close cancels the session ctx — exactly what a WebSocket/gRPC drop does.
	s.Close()

	// The action stays pending (resumable), not expired/denied; the tool did not
	// run; and the tool call is left without a result so a resume can complete it.
	assert.Equal(t, domain.ActionPending, repo.Action(actionID).Status)
	assert.Empty(t, exec.calls)
	msgs, _ := repo.ListMessages(context.Background(), s.ThreadID())
	var calls, results int
	for _, m := range msgs {
		switch m.Role {
		case domain.RoleToolCall:
			calls++
		case domain.RoleToolResult:
			results++
		}
	}
	assert.Equal(t, 1, calls, "the tool call is persisted")
	assert.Equal(t, 0, results, "no tool result is persisted on disconnect")
}

// The confirm prompt the operator approves must show an optional positional
// (here the source run a snapshot-mode run is pinned to), not only the node.
func TestCommandString_ShowsOptionalPositionalInConfirmPrompt(t *testing.T) {
	def := ports.ToolDef{
		Name: "node_run", Mutating: true, CLIPath: []string{"node", "run"},
		ParamOrder: []string{"project", "schema", "table", "source-run-id"},
	}
	got := commandString("continuo", def, map[string]string{
		"project": "finance", "schema": "analytics", "table": "orders",
		"source-run-id": "3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b",
	})
	assert.Equal(t, "continuo node run finance analytics orders 3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b", got)
}

// Absent and whitespace-only optional values are left out of the displayed
// command, matching the argv the executor builds.
func TestCommandString_SkipsBlankOptionalPositional(t *testing.T) {
	def := ports.ToolDef{
		Name: "node_run", CLIPath: []string{"node", "run"},
		ParamOrder: []string{"project", "schema", "table", "source-run-id"},
	}
	got := commandString("continuo", def, map[string]string{
		"project": "finance", "schema": "analytics", "table": "orders", "source-run-id": "  ",
	})
	assert.Equal(t, "continuo node run finance analytics orders", got)
}

// The confirm prompt of a seed's full refresh shows every object the operator
// acknowledges, as the --acknowledge pairs the executor appends.
func TestCommandString_ShowsEachItemOfAListFlagInConfirmPrompt(t *testing.T) {
	got := commandString("continuo", fullRefreshDef, map[string]string{
		"project": "finance", "schema": "raw", "table": "customers",
		"acknowledge": `["bi.customer_report","bi.churn"]`,
	})
	assert.Equal(t, "continuo node full-refresh finance raw customers --acknowledge bi.customer_report --acknowledge bi.churn", got)
}
