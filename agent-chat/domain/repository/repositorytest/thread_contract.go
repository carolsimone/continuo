// Package repositorytest holds the contract suite of agent-chat's thread
// repository port and the in-memory fake the suite holds to it, so the fake
// the session tests use and the Postgres adapter behave alike.
package repositorytest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/domain/repository"
)

// RunThreadContract runs the thread repository contract against the store
// newStore returns. Each subtest gets its own store; a store starts empty of
// the threads the suite creates.
func RunThreadContract(t *testing.T, newStore func(t *testing.T) repository.ThreadRepository) {
	t.Run("a thread is read back only by its owner", func(t *testing.T) {
		repo, ctx := newStore(t), context.Background()
		th, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)

		got, err := repo.GetThread(ctx, th.ID, "alice")
		require.NoError(t, err)
		assert.Equal(t, th.ID, got.ID)
		assert.Equal(t, "alice", got.UserID)

		_, err = repo.GetThread(ctx, th.ID, "bob")
		assert.True(t, errors.Is(err, repository.ErrNotFound), "another user's read: want ErrNotFound, got %v", err)
		_, err = repo.GetThread(ctx, uuid.New(), "alice")
		assert.True(t, errors.Is(err, repository.ErrNotFound), "a missing thread: want ErrNotFound, got %v", err)
	})

	t.Run("every kind of row is read back in order", func(t *testing.T) {
		repo, ctx := newStore(t), context.Background()
		th, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)

		rows := []struct {
			role    domain.Role
			content domain.Content
		}{
			{domain.RoleUser, domain.TextContent{Text: "how is daily?"}},
			{domain.RoleThinking, domain.ThinkingContent{Thinking: "", Signature: "c2lnLTE="}},
			{domain.RoleAssistant, domain.TextContent{Text: "Checking."}},
			{domain.RoleToolCall, domain.ToolCallContent{CallID: "toolu_1", Tool: "schedule_status", Args: map[string]string{"name": "daily"}}},
			{domain.RoleToolResult, domain.ToolResultContent{CallID: "toolu_1", Output: `{"ok":true}`}},
			{domain.RoleThinking, domain.ThinkingContent{Thinking: "a summary", Signature: "c2lnLTI="}},
			{domain.RoleAssistant, domain.TextContent{Text: "It ran."}},
			{domain.RoleNotice, domain.NewNotice(domain.NoticeCutOff)},
		}
		for _, r := range rows {
			m, err := repo.AppendMessage(ctx, th.ID, r.role, r.content)
			require.NoError(t, err)
			assert.Equal(t, r.role, m.Role)
		}

		got, err := repo.ListMessages(ctx, th.ID)
		require.NoError(t, err)
		require.Len(t, got, len(rows))
		for i, r := range rows {
			assert.Equal(t, i+1, got[i].Seq, "row %d", i)
			assert.Equal(t, th.ID, got[i].ThreadID, "row %d", i)
			assert.Equal(t, r.role, got[i].Role, "row %d", i)
			assert.Equal(t, r.content, got[i].Content, "row %d", i)
			assert.False(t, got[i].Refused, "row %d", i)
		}
	})

	t.Run("a row whose content does not fit its role is refused", func(t *testing.T) {
		repo, ctx := newStore(t), context.Background()
		th, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)

		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleThinking, domain.TextContent{Text: "x"})
		require.Error(t, err)
		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleNotice, domain.ThinkingContent{Signature: "s"})
		require.Error(t, err)
		got, err := repo.ListMessages(ctx, th.ID)
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("a refused turn marks the rows of the given seqs, in its own thread", func(t *testing.T) {
		repo, ctx := newStore(t), context.Background()
		th, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)
		other, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)

		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleUser, domain.TextContent{Text: "first"})
		require.NoError(t, err)
		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleAssistant, domain.TextContent{Text: "answer"})
		require.NoError(t, err)
		question, err := repo.AppendMessage(ctx, th.ID, domain.RoleUser, domain.TextContent{Text: "second"})
		require.NoError(t, err)
		call, err := repo.AppendMessage(ctx, th.ID, domain.RoleToolCall, domain.ToolCallContent{CallID: "c1", Tool: "t", Args: map[string]string{}})
		require.NoError(t, err)
		_, err = repo.AppendMessage(ctx, other.ID, domain.RoleUser, domain.TextContent{Text: "elsewhere"})
		require.NoError(t, err)
		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleUser, domain.TextContent{Text: "written by another connection"})
		require.NoError(t, err)
		result, err := repo.AppendMessage(ctx, th.ID, domain.RoleToolResult, domain.ToolResultContent{CallID: "c1", Output: "ok"})
		require.NoError(t, err)

		require.NoError(t, repo.MarkRefused(ctx, th.ID, []int{question.Seq, call.Seq, result.Seq}))
		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleNotice, domain.NewNotice(domain.NoticeModelRefusal))
		require.NoError(t, err)

		got, err := repo.ListMessages(ctx, th.ID)
		require.NoError(t, err)
		var refused []bool
		for _, m := range got {
			refused = append(refused, m.Refused)
		}
		assert.Equal(t, []bool{false, false, true, true, false, true, false}, refused)

		others, err := repo.ListMessages(ctx, other.ID)
		require.NoError(t, err)
		require.Len(t, others, 1)
		assert.False(t, others[0].Refused)
	})

	t.Run("a pending action is resumable until it is resolved", func(t *testing.T) {
		repo, ctx := newStore(t), context.Background()
		th, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)

		_, err = repo.GetPendingAction(ctx, th.ID)
		assert.True(t, errors.Is(err, repository.ErrNotFound), "no action yet: want ErrNotFound, got %v", err)

		now := time.Now().UTC().Truncate(time.Millisecond)
		a := &domain.PendingAction{
			ID: uuid.New(), ThreadID: th.ID, Tool: "run_cancel", Args: map[string]string{"run-id": "r1"},
			Summary: "Run `continuo run cancel r1`?", Status: domain.ActionPending,
			CreatedAt: now, ExpiresAt: now.Add(time.Hour),
		}
		require.NoError(t, repo.CreatePendingAction(ctx, a))

		got, err := repo.GetPendingAction(ctx, th.ID)
		require.NoError(t, err)
		assert.Equal(t, a.ID, got.ID)
		assert.Equal(t, a.Args, got.Args)
		assert.Equal(t, a.Summary, got.Summary)

		require.NoError(t, repo.ResolvePendingAction(ctx, a.ID, domain.ActionApproved))
		_, err = repo.GetPendingAction(ctx, th.ID)
		assert.True(t, errors.Is(err, repository.ErrNotFound), "a resolved action: want ErrNotFound, got %v", err)
		err = repo.ResolvePendingAction(ctx, a.ID, domain.ActionDenied)
		assert.True(t, errors.Is(err, repository.ErrNotFound), "resolving twice: want ErrNotFound, got %v", err)
	})

	t.Run("a thread is idle until a row is appended, and deleted with its rows", func(t *testing.T) {
		repo, ctx := newStore(t), context.Background()
		th, err := repo.CreateThread(ctx, "alice")
		require.NoError(t, err)
		_, err = repo.AppendMessage(ctx, th.ID, domain.RoleUser, domain.TextContent{Text: "hi"})
		require.NoError(t, err)

		idle, err := repo.ListIdleThreads(ctx, time.Now().Add(-time.Hour), 10)
		require.NoError(t, err)
		assert.Empty(t, idle, "a thread updated just now is not idle an hour ago")
		idle, err = repo.ListIdleThreads(ctx, time.Now().Add(time.Hour), 10)
		require.NoError(t, err)
		require.Len(t, idle, 1)
		assert.Equal(t, th.ID, idle[0].ID)

		require.NoError(t, repo.DeleteThread(ctx, th.ID))
		_, err = repo.GetThread(ctx, th.ID, "alice")
		assert.True(t, errors.Is(err, repository.ErrNotFound), "a deleted thread: want ErrNotFound, got %v", err)
		msgs, err := repo.ListMessages(ctx, th.ID)
		require.NoError(t, err)
		assert.Empty(t, msgs)
	})
}
