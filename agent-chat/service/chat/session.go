package chat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/domain/repository"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/google/uuid"
)

// EventSink receives streaming events for one chat turn. All methods must be
// safe to call concurrently. Implementations decide whether to write to SSE,
// a channel, or a recorder.
type EventSink interface {
	// Thread is emitted once on session start with the thread's UUID.
	Thread(id uuid.UUID)
	// History is emitted on resume with the existing messages.
	History(msgs []ReplayedMessage)
	// Tool is emitted before a non-mutating tool call is executed, or after
	// a mutating call is approved, with the human-readable CLI command.
	Tool(command string)
	// Text is emitted for each assistant text delta during streaming.
	Text(delta string)
	// Final is emitted when the provider produces text and no tool calls.
	Final(text string)
	// ConfirmRequest is emitted when a mutating tool call awaits human approval.
	ConfirmRequest(actionID uuid.UUID, summary string)
	// Error is emitted for terminal turn errors (rate_limited, iteration_limit, etc.).
	Error(code, message string)
	// Notice is emitted when continuo writes a notice into the thread, at the
	// end of its turn: a model_refusal notice replaces the refused answer's
	// text the person was shown and is followed by an empty Final, and a
	// cut_off notice follows the Final of the answer it is about.
	Notice(n domain.NoticeContent)
}

// ReplayedMessage is one stored message of a resumed thread. Command is what a
// tool call shows in place of its tool and arguments: the CLI command Tool is
// emitted with, or the tool's name when the catalog has no such tool. It is
// empty for every other message.
type ReplayedMessage struct {
	domain.Message
	Command string
}

// Config holds tunable parameters for a Session.
type Config struct {
	// SystemPrompt is prepended to every provider request.
	SystemPrompt string
	// MaxIterations caps the tool→result loop per turn to prevent runaway agents.
	MaxIterations int
	// MaxTurnTokens caps the token spend of one turn, what its provider calls
	// add beyond the prompt the turn starts from.
	MaxTurnTokens int
	// WindowTokens is the token budget passed to the sliding-window trimmer.
	WindowTokens int
	// ConfirmTTL is how long the session waits for a mutating tool approval.
	ConfirmTTL time.Duration
	// CLIName is the binary name used in human-readable command display (e.g. "continuo").
	CLIName string
}

// Deps bundles all collaborators required by a Session.
type Deps struct {
	Provider ports.LLMProvider
	Catalog  ports.ToolCatalog
	Executor ports.ToolExecutor
	Repo     repository.ThreadRepository
	Limiter  ports.RateLimiter
	// Metrics counts the model's answers; nil counts nothing.
	Metrics ports.ChatMetrics
	Logger  *slog.Logger
	Cfg     Config
}

// confirmReply carries the user's decision on a pending action.
type confirmReply struct {
	actionID uuid.UUID
	approved bool
}

// Session is a per-connection agent loop that serializes turns for one user
// on one thread. Its Run goroutine must be started by the caller.
type Session struct {
	threadID uuid.UUID
	userID   string
	deps     Deps
	sink     EventSink

	// ctx / cancel govern the session lifetime; Close cancels ctx causing Run to exit.
	ctx    context.Context
	cancel context.CancelFunc

	queue    chan string       // inbound user messages
	confirms chan confirmReply // confirm/deny replies for pending actions
	done     chan struct{}     // closed when Run returns

	// turnCancel holds the cancel func for the in-flight turn (cap 1).
	// Interrupt pushes to this channel; the turn goroutine reads it.
	turnCancel chan context.CancelFunc

	// resumed is a pending tool confirmation carried over from a previous
	// connection. It is set on resume when a still-pending, non-expired action
	// exists, and cleared once handled. The approval/denial for it arrives
	// outside any in-flight turn and is processed by Run between turns. Accessed
	// only from the Run goroutine, so it needs no lock.
	resumed *domain.PendingAction

	// turnRows are the seqs of the rows the current turn wrote: its question,
	// and the answers' rows and tool results stored since. A Model refusal
	// marks exactly these rows, so a row another connection to the thread
	// wrote meanwhile is not marked. Accessed only from the Run goroutine.
	turnRows []int

	mu     sync.Mutex
	closed bool
}

// NewSession creates or resumes a chat session. If threadID is empty a new
// thread is created; otherwise the existing thread is loaded and its history
// is replayed to the sink.
func NewSession(ctx context.Context, deps Deps, userID, threadID string, sink EventSink) (*Session, error) {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.Metrics == nil {
		deps.Metrics = ports.NopChatMetrics{}
	}

	var thread *domain.Thread
	var err error

	if threadID == "" {
		thread, err = deps.Repo.CreateThread(ctx, userID)
		if err != nil {
			return nil, fmt.Errorf("create thread: %w", err)
		}
	} else {
		id, parseErr := uuid.Parse(threadID)
		if parseErr != nil {
			return nil, fmt.Errorf("invalid thread id: %w", parseErr)
		}
		thread, err = deps.Repo.GetThread(ctx, id, userID)
		if err != nil {
			return nil, fmt.Errorf("get thread: %w", err)
		}
	}

	sink.Thread(thread.ID)

	// resumed holds a pending confirmation carried over from a previous
	// connection, if any (only meaningful when resuming an existing thread).
	var resumed *domain.PendingAction

	if threadID != "" {
		msgs, err := deps.Repo.ListMessages(ctx, thread.ID)
		if err != nil {
			return nil, fmt.Errorf("list messages: %w", err)
		}
		if len(msgs) > 0 {
			sink.History(replayed(deps, msgs))
		}

		// If a mutating tool confirmation was still pending (and not yet expired)
		// when the previous connection dropped, re-offer it so an approval can
		// run the tool and continue the turn. ErrNotFound simply means there is
		// nothing to resume.
		action, err := deps.Repo.GetPendingAction(ctx, thread.ID)
		switch {
		case err == nil:
			resumed = action
			sink.ConfirmRequest(action.ID, action.Summary)
		case errors.Is(err, repository.ErrNotFound):
			// nothing to resume
		default:
			return nil, fmt.Errorf("get pending action: %w", err)
		}
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)

	s := &Session{
		threadID:   thread.ID,
		userID:     userID,
		deps:       deps,
		sink:       sink,
		ctx:        sessionCtx,
		cancel:     sessionCancel,
		queue:      make(chan string, 64),
		confirms:   make(chan confirmReply, 16),
		done:       make(chan struct{}),
		turnCancel: make(chan context.CancelFunc, 1),
		resumed:    resumed,
	}
	return s, nil
}

// ThreadID returns the UUID of the thread this session operates on.
func (s *Session) ThreadID() uuid.UUID {
	return s.threadID
}

// Enqueue submits a user message for processing. It is rate-limited; if the
// user exceeds their per-minute quota the sink receives an error event and
// the message is dropped.
func (s *Session) Enqueue(text string) {
	allowed, err := s.deps.Limiter.Allow(s.ctx, s.userID)
	if err != nil {
		// Fail open: a transient limiter-backend failure must not block a
		// legitimate user. Log it so a persistent outage is visible.
		s.deps.Logger.Warn("rate limiter backend error; allowing message", "user_id", s.userID, "error", err)
	} else if !allowed {
		s.sink.Error("rate_limited", "too many messages; please wait before sending another")
		return
	}
	select {
	case s.queue <- text:
	default:
		s.sink.Error("queue_full", "message queue is full; please wait before sending another")
	}
}

// Confirm submits the user's approval or denial for a pending action.
func (s *Session) Confirm(actionID uuid.UUID, approved bool) {
	select {
	case s.confirms <- confirmReply{actionID: actionID, approved: approved}:
	default:
	}
}

// Interrupt cancels the in-flight turn, if any. The current turn emits
// Final("") and exits; the next queued message will start a new turn.
func (s *Session) Interrupt() {
	select {
	case cancel := <-s.turnCancel:
		cancel()
		// Return the func so runTurn's deferred drain can collect it.
		s.turnCancel <- cancel
	default:
	}
}

// Close shuts down the session. It cancels the session context and waits
// for Run to return.
func (s *Session) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	<-s.done
}

// maxResponseTokens is the per-call token cap sent to the provider: what one
// answer may use, the model's thinking included. It bounds individual answers
// independently of the cumulative turn budget.
const maxResponseTokens = 16000

// interruptedOutput is the result stored for a tool call of an answer that the
// person interrupted before the call ran, so every stored tool call keeps a
// result.
const interruptedOutput = `{"error":"the user interrupted the turn before this call ran; it did not run"}`

// cutOffOutput is the result stored for a tool call of an answer that reached
// its token limit: the call never runs.
const cutOffOutput = `{"error":"the answer reached its length limit before this call could run; it did not run"}`

// Run is the main event loop. It must be started in a goroutine by the
// caller. It runs until either the provided ctx is cancelled or Close() is
// called — whichever comes first.
func (s *Session) Run(ctx context.Context) {
	defer close(s.done)
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ctx.Done():
			return
		case text := <-s.queue:
			s.runTurn(text)
		case reply := <-s.confirms:
			// A confirm reaching the Run loop arrived between turns: while a turn
			// is in flight, runTurn blocks here and executeWithConfirm consumes
			// confirms itself, so this case fires only when idle. It is the
			// approval/denial for a confirmation resumed from a prior connection.
			s.handleResumedConfirm(reply)
		}
	}
}

// runTurn persists the user message, then drives the provider→tool loop.
func (s *Session) runTurn(text string) {
	// Persist user message.
	s.turnRows = nil
	if err := s.appendTurnRow(s.ctx, domain.RoleUser, domain.TextContent{Text: text}); err != nil {
		s.sink.Error("internal", fmt.Sprintf("persist user message: %v", err))
		return
	}
	s.driveTurn(nil)
}

// driveTurn runs the provider→tool loop up to MaxIterations times against the
// current persisted history, emitting events to the sink throughout. The caller
// appends whatever message starts the turn first — a user message for a fresh
// turn, or the tool result for a resumed confirmation. pending are tool calls
// of the last answer that have no result yet; they run before the first
// provider call.
func (s *Session) driveTurn(pending []ports.ToolCall) {
	ctx := s.ctx

	// Set up a per-turn context so Interrupt() can abort only this turn.
	turnCtx, turnCancel := context.WithCancel(ctx)
	defer turnCancel()
	// Publish the cancel func so Interrupt() can pull it.
	s.turnCancel <- turnCancel
	defer func() { <-s.turnCancel }()

	if len(pending) > 0 && !s.runToolCalls(turnCtx, pending) {
		return
	}

	var tokenSpend int

	for iter := 0; iter < s.deps.Cfg.MaxIterations; iter++ {
		// The budget bounds how many provider calls a turn may make, not what
		// the last call produced: it is checked before starting a call, so the
		// tool calls of the iteration that crossed it have already run and a
		// final answer that crossed it has already been delivered. Dropping a
		// tool call the model produced would leave persisted text describing
		// an action that never happened.
		if tokenSpend > s.deps.Cfg.MaxTurnTokens {
			s.sink.Error("token_budget", "turn exceeded token budget")
			return
		}

		// Load and window the conversation history.
		allMsgs, err := s.deps.Repo.ListMessages(ctx, s.threadID)
		if err != nil {
			s.sink.Error("internal", fmt.Sprintf("list messages: %v", err))
			return
		}
		msgs := window(requestHistory(allMsgs), s.deps.Cfg.WindowTokens)

		req := ports.TurnRequest{
			System:    s.deps.Cfg.SystemPrompt,
			Messages:  msgs,
			Tools:     s.deps.Catalog.Tools(),
			MaxTokens: maxResponseTokens,
		}

		// Stream one provider turn with one retry on transient failure.
		// Retry is only attempted if the first attempt streamed nothing; if any
		// delta was emitted we must not retry (that would duplicate streamed text).
		var result *ports.TurnResult
		var streamed bool
		result, err = s.deps.Provider.StreamTurn(turnCtx, req, func(delta string) {
			streamed = true
			s.sink.Text(delta)
		})
		if err != nil {
			if turnCtx.Err() != nil {
				s.sink.Final("")
				return
			}
			if streamed {
				// Partial stream already delivered — do not retry to avoid duplication.
				if strings.Contains(err.Error(), "429") {
					s.sink.Error("rate_limited", fmt.Sprintf("provider rate limit: %v", err))
				} else {
					s.sink.Error("provider_unavailable", fmt.Sprintf("provider error: %v", err))
				}
				return
			}
			// Nothing streamed yet — safe to retry once.
			var streamed2 bool
			result, err = s.deps.Provider.StreamTurn(turnCtx, req, func(delta string) {
				streamed2 = true
				s.sink.Text(delta)
			})
			_ = streamed2
			if err != nil {
				if turnCtx.Err() != nil {
					s.sink.Final("")
					return
				}
				if strings.Contains(err.Error(), "429") {
					s.sink.Error("rate_limited", fmt.Sprintf("provider rate limit: %v", err))
				} else {
					s.sink.Error("provider_unavailable", fmt.Sprintf("provider error: %v", err))
				}
				return
			}
		}

		// Check for interrupt after provider call.
		if turnCtx.Err() != nil {
			s.sink.Final("")
			return
		}

		// Spend is what the turn added: uncached input, output and, after the
		// first call, tokens written into the prompt cache. The first call's
		// cache write is the prompt the turn starts from (tool catalog, system
		// prompt and windowed thread), which is written whole when the cache is
		// cold and may alone exceed the budget. A later call's cache write is
		// what the turn appended, such as a tool result. Tokens served from
		// cache cost almost nothing to re-read and are not spend.
		tokenSpend += result.Usage.InputTokens + result.Usage.OutputTokens
		if iter > 0 {
			tokenSpend += result.Usage.CacheCreationInputTokens
		}
		calls := result.ToolCalls()
		s.deps.Logger.Info("provider turn",
			"thread_id", s.threadID.String(),
			"iteration", iter,
			"model", result.Model,
			"stop_reason", string(result.StopReason),
			"input_tokens", result.Usage.InputTokens,
			"cache_creation_input_tokens", result.Usage.CacheCreationInputTokens,
			"cache_read_input_tokens", result.Usage.CacheReadInputTokens,
			"output_tokens", result.Usage.OutputTokens,
			"turn_spend", tokenSpend,
			"tool_calls", len(calls),
		)
		s.deps.Metrics.Answer(result.Model, result.StopReason, result.RefusalCategory)

		switch result.StopReason {
		case ports.StopRefusal:
			s.refuseTurn(ctx, result.RefusalCategory)
			return
		case ports.StopMaxTokens:
			s.storeCutOffAnswer(ctx, result)
			return
		}

		if !s.storeAnswer(ctx, result) {
			return
		}

		// No tool calls — this is the final response.
		if len(calls) == 0 {
			s.sink.Final(result.Text())
			return
		}

		if !s.runToolCalls(turnCtx, calls) {
			return
		}
	}

	// Iteration cap reached without the model producing a final text response.
	s.sink.Error("iteration_limit", fmt.Sprintf("turn exceeded %d iterations", s.deps.Cfg.MaxIterations))
}

// storeAnswer stores each block of the answer as its own row, in the answer's
// order: a thinking row per thinking block, an assistant row per text block
// that holds text, and a tool_call row per tool call. A thinking block is
// stored even when its text is empty. It reports false, after an error event,
// when a row cannot be stored.
func (s *Session) storeAnswer(ctx context.Context, result *ports.TurnResult) bool {
	for _, block := range result.Blocks {
		var role domain.Role
		switch b := block.(type) {
		case domain.ThinkingContent:
			role = domain.RoleThinking
		case domain.TextContent:
			if b.Text == "" {
				continue
			}
			role = domain.RoleAssistant
		case domain.ToolCallContent:
			role = domain.RoleToolCall
		default:
			continue
		}
		if err := s.appendTurnRow(ctx, role, block); err != nil {
			s.sink.Error("internal", fmt.Sprintf("persist %s message: %v", role, err))
			return false
		}
	}
	return true
}

// storeCutOffAnswer ends a turn whose answer reached its token limit. The
// answer is stored as it came, its tool calls each with a result saying they
// did not run (the model stopped before it could act on their results), and
// is sent as the turn's final, followed by a cut_off notice. An answer that
// holds no text and no tool call, only thinking, stores no row.
func (s *Session) storeCutOffAnswer(ctx context.Context, result *ports.TurnResult) {
	calls := result.ToolCalls()
	if result.Text() != "" || len(calls) > 0 {
		if !s.storeAnswer(ctx, result) {
			return
		}
		if !s.storeNotRun(ctx, calls, cutOffOutput) {
			return
		}
	}
	s.sink.Final(result.Text())
	s.addNotice(ctx, domain.NoticeCutOff)
}

// runToolCalls runs the calls of one answer in order and stores each result.
// It reports whether the turn goes on. It stops the turn on an interrupt, after
// storing an interrupted result for each call that did not run, then Final(""),
// so every stored call keeps a result; on a disconnect while a mutating call
// awaits approval, leaving that call and the ones after it without a result for
// the resumed confirmation to run; and on a storage error.
func (s *Session) runToolCalls(turnCtx context.Context, calls []ports.ToolCall) bool {
	ctx := s.ctx
	for i, call := range calls {
		toolResult, suspended := s.executeWithConfirm(turnCtx, call)
		if suspended {
			return false
		}
		if !s.storeToolResult(ctx, call.ID, toolResult) {
			return false
		}
		if turnCtx.Err() != nil {
			if s.storeNotRun(ctx, calls[i+1:], interruptedOutput) {
				s.sink.Final("")
			}
			return false
		}
	}
	return true
}

// appendTurnRow stores a row of the current turn and records its seq in
// turnRows.
func (s *Session) appendTurnRow(ctx context.Context, role domain.Role, content domain.Content) error {
	m, err := s.deps.Repo.AppendMessage(ctx, s.threadID, role, content)
	if err != nil {
		return err
	}
	s.turnRows = append(s.turnRows, m.Seq)
	return nil
}

// storeNotRun stores, for each of calls, an error result with output saying
// the call did not run. It reports false, after an error event, when a row
// cannot be stored.
func (s *Session) storeNotRun(ctx context.Context, calls []ports.ToolCall, output string) bool {
	for _, call := range calls {
		if !s.storeToolResult(ctx, call.ID, ports.ToolResult{Output: output, IsError: true}) {
			return false
		}
	}
	return true
}

// storeToolResult stores the result of the call callID. It reports false,
// after an error event, when the row cannot be stored.
func (s *Session) storeToolResult(ctx context.Context, callID string, r ports.ToolResult) bool {
	content := domain.ToolResultContent{CallID: callID, Output: r.Output, IsError: r.IsError}
	if err := s.appendTurnRow(ctx, domain.RoleToolResult, content); err != nil {
		s.sink.Error("internal", fmt.Sprintf("persist tool result: %v", err))
		return false
	}
	return true
}

// refuseTurn ends a turn the model provider refused: it stores none of the
// refused answer, marks the rows the turn wrote (turnRows, from the person's
// question on) as refused, so they stay visible and are left out of every
// later request, and writes a model_refusal notice, followed by an empty
// final for a client that does not know notices.
func (s *Session) refuseTurn(ctx context.Context, category string) {
	s.deps.Logger.Info("model refusal", "thread_id", s.threadID.String(), "category", category)
	if err := s.deps.Repo.MarkRefused(ctx, s.threadID, s.turnRows); err != nil {
		s.sink.Error("internal", fmt.Sprintf("mark refused turn: %v", err))
		return
	}
	if s.addNotice(ctx, domain.NoticeModelRefusal) {
		s.sink.Final("")
	}
}

// addNotice stores the notice of code in the thread and shows it. It reports
// false, after an error event, when the notice cannot be stored.
func (s *Session) addNotice(ctx context.Context, code domain.NoticeCode) bool {
	n := domain.NewNotice(code)
	if _, err := s.deps.Repo.AppendMessage(ctx, s.threadID, domain.RoleNotice, n); err != nil {
		s.sink.Error("internal", fmt.Sprintf("persist notice: %v", err))
		return false
	}
	s.sink.Notice(n)
	return true
}

// executeWithConfirm runs one tool call, pausing for human approval when the
// tool is marked Mutating. It returns the tool result and whether the turn was
// suspended: suspended is true only when the client disconnected while awaiting
// approval, in which case the pending action is left pending (resumable) and the
// returned result must be ignored (the caller stops the turn without persisting
// a result). In every other case suspended is false and the result is populated.
func (s *Session) executeWithConfirm(ctx context.Context, call ports.ToolCall) (ports.ToolResult, bool) {
	def, ok := s.deps.Catalog.Lookup(call.Name)
	if !ok {
		return ports.ToolResult{
			Output:  fmt.Sprintf(`{"error":"unknown tool %q"}`, call.Name),
			IsError: true,
		}, false
	}

	cmd := commandString(s.deps.Cfg.CLIName, def, call.Args)

	if !def.Mutating {
		s.sink.Tool(cmd)
		return s.deps.Executor.Execute(ctx, s.userID, s.threadID, call), false
	}

	// Mutating tool: create a pending action and wait for approval.
	now := time.Now()
	action := &domain.PendingAction{
		ID:        uuid.New(),
		ThreadID:  s.threadID,
		Tool:      call.Name,
		Args:      call.Args,
		Summary:   fmt.Sprintf("Run `%s`?", cmd),
		Status:    domain.ActionPending,
		CreatedAt: now,
		ExpiresAt: now.Add(s.deps.Cfg.ConfirmTTL),
	}

	if err := s.deps.Repo.CreatePendingAction(ctx, action); err != nil {
		return ports.ToolResult{
			Output:  fmt.Sprintf(`{"error":"failed to create pending action: %v"}`, err),
			IsError: true,
		}, false
	}

	// Drain any stale confirm replies that arrived before this action was
	// created. Without this drain, a burst of prior-action replies can fill
	// the channel and cause the live approval to be dropped.
	for {
		select {
		case <-s.confirms:
		default:
			goto drained
		}
	}
drained:

	s.sink.ConfirmRequest(action.ID, action.Summary)

	denial := ports.ToolResult{
		Output:  `{"denied":"the user declined this action; do not retry"}`,
		IsError: true,
	}

	timer := time.NewTimer(s.deps.Cfg.ConfirmTTL)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			// Distinguish a disconnect from an in-session interrupt. When the
			// whole session is shutting down (s.ctx cancelled — the gRPC stream
			// dropped or the component is stopping), leave the action pending and
			// non-expired so a reconnect can resume the confirmation; do not run
			// the tool and do not persist a result. When only this turn was
			// cancelled (Interrupt, s.ctx still alive), expire the action — the
			// user actively abandoned it.
			if s.ctx.Err() != nil {
				return ports.ToolResult{}, true
			}
			_ = s.deps.Repo.ResolvePendingAction(context.Background(), action.ID, domain.ActionExpired)
			return denial, false

		case <-timer.C:
			_ = s.deps.Repo.ResolvePendingAction(context.Background(), action.ID, domain.ActionExpired)
			return denial, false

		case reply := <-s.confirms:
			if reply.actionID != action.ID {
				// Stale reply for a different action; keep waiting.
				continue
			}
			if !reply.approved {
				_ = s.deps.Repo.ResolvePendingAction(ctx, action.ID, domain.ActionDenied)
				return denial, false
			}
			_ = s.deps.Repo.ResolvePendingAction(ctx, action.ID, domain.ActionApproved)
			s.sink.Tool(cmd)
			return s.deps.Executor.Execute(ctx, s.userID, s.threadID, call), false
		}
	}
}

// handleResumedConfirm processes the approval or denial of a confirmation that
// was resumed from a previous connection (see Run). The matching tool call, the
// first of its answer without a result, was persisted before the disconnect;
// this appends its result — the tool's output on approval, a denial marker
// otherwise — and then continues the turn: the answer's later calls run, and
// the model reacts to the outcome.
func (s *Session) handleResumedConfirm(reply confirmReply) {
	if s.resumed == nil || reply.actionID != s.resumed.ID {
		return // not the resumed action (or nothing to resume)
	}
	action := s.resumed
	s.resumed = nil

	dangling := s.danglingToolCalls()
	if len(dangling) == 0 {
		// No dangling tool call to complete (history already consistent); just
		// record the terminal status so the row is not left pending.
		status := domain.ActionApproved
		if !reply.approved {
			status = domain.ActionDenied
		}
		_ = s.deps.Repo.ResolvePendingAction(s.ctx, action.ID, status)
		return
	}

	call := dangling[0]
	var toolResult ports.ToolResult
	if reply.approved {
		if err := s.deps.Repo.ResolvePendingAction(s.ctx, action.ID, domain.ActionApproved); err != nil {
			s.sink.Error("internal", fmt.Sprintf("approve pending action: %v", err))
			return
		}
		if def, ok := s.deps.Catalog.Lookup(call.Name); ok {
			s.sink.Tool(commandString(s.deps.Cfg.CLIName, def, call.Args))
		}
		toolResult = s.deps.Executor.Execute(s.ctx, s.userID, s.threadID, call)
	} else {
		_ = s.deps.Repo.ResolvePendingAction(s.ctx, action.ID, domain.ActionDenied)
		toolResult = ports.ToolResult{
			Output:  `{"denied":"the user declined this action; do not retry"}`,
			IsError: true,
		}
	}

	if !s.storeToolResult(s.ctx, call.ID, toolResult) {
		return
	}

	// Continue the turn: the answer's remaining calls run, then the model sees
	// the results and produces a reply.
	s.driveTurn(dangling[1:])
}

// danglingToolCalls returns the tool calls stored after the thread's last
// user message that have no result, in order: the calls of the answer whose
// confirmation was suspended on a prior connection, from the suspended one on.
// It records the rows from that user message on as the resumed turn's rows.
func (s *Session) danglingToolCalls() []ports.ToolCall {
	msgs, err := s.deps.Repo.ListMessages(s.ctx, s.threadID)
	if err != nil {
		return nil
	}
	start := 0
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == domain.RoleUser {
			start = i
			break
		}
	}
	s.turnRows = nil
	for _, m := range msgs[start:] {
		s.turnRows = append(s.turnRows, m.Seq)
	}
	resolved := map[string]bool{}
	for _, m := range msgs[start:] {
		if rc, ok := m.Content.(domain.ToolResultContent); ok {
			resolved[rc.CallID] = true
		}
	}
	var out []ports.ToolCall
	for _, m := range msgs[start:] {
		if cc, ok := m.Content.(domain.ToolCallContent); ok && !resolved[cc.CallID] {
			out = append(out, ports.ToolCallOf(cc))
		}
	}
	return out
}

// replayed gives each stored tool call the command it shows.
func replayed(deps Deps, msgs []domain.Message) []ReplayedMessage {
	out := make([]ReplayedMessage, 0, len(msgs))
	for _, m := range msgs {
		r := ReplayedMessage{Message: m}
		if cc, ok := m.Content.(domain.ToolCallContent); ok {
			r.Command = cc.Tool
			if def, ok := deps.Catalog.Lookup(cc.Tool); ok {
				r.Command = commandString(deps.Cfg.CLIName, def, cc.Args)
			}
		}
		out = append(out, r)
	}
	return out
}

// commandString renders the CLI command as a human-readable string for display.
// It mirrors the argv construction in the cliexec adapter without importing it:
// the positionals in ParamOrder, then --<flag> <value> once per value of each
// chat flag. A list value that does not decode is shown as sent, since the
// executor refuses it.
func commandString(cliName string, def ports.ToolDef, args map[string]string) string {
	parts := append([]string{cliName}, def.CLIPath...)
	for _, name := range def.ParamOrder {
		if v, ok := args[name]; ok && strings.TrimSpace(v) != "" {
			parts = append(parts, v)
		}
	}
	for _, p := range def.Params {
		raw, ok := args[p.Name]
		if !p.Flag || !ok {
			continue
		}
		vals, err := p.Values(raw)
		if err != nil {
			vals = []string{raw}
		}
		for _, v := range vals {
			parts = append(parts, "--"+p.Name, v)
		}
	}
	return strings.Join(parts, " ")
}
