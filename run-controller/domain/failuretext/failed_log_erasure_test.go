package failuretext_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
)

func TestReason_TrimsAndRequiresText(t *testing.T) {
	got, err := failuretext.Reason("  ticket GDPR-12 ")
	require.NoError(t, err)
	assert.Equal(t, "ticket GDPR-12", got)

	for _, empty := range []string{"", "   ", "\t\n"} {
		_, err := failuretext.Reason(empty)
		require.ErrorIs(t, err, failuretext.ErrInvalid, "reason %q", empty)
		assert.Equal(t, "reason is required", err.Error())
	}
}

// Attempts are counted from 0, so attempt 0 is a task's first try and
// only a negative number is malformed.
func TestNamedAttempts_AcceptsAttemptZeroAndRefusesMalformedReferences(t *testing.T) {
	task := uuid.New()
	got, err := failuretext.NamedAttempts([]failuretext.AttemptRef{{TaskID: task, Attempt: 0}})
	require.NoError(t, err)
	assert.Equal(t, []failuretext.AttemptRef{{TaskID: task, Attempt: 0}}, got)

	cases := map[string]struct {
		refs []failuretext.AttemptRef
		msg  string
	}{
		"no attempt":       {nil, "attempts must name at least one attempt"},
		"no task id":       {[]failuretext.AttemptRef{{TaskID: task}, {Attempt: 1}}, "attempts[1]: task_id is required"},
		"negative attempt": {[]failuretext.AttemptRef{{TaskID: task, Attempt: -1}}, "attempts[0]: attempt -1 is negative; attempts are counted from 0"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := failuretext.NamedAttempts(c.refs)
			require.ErrorIs(t, err, failuretext.ErrInvalid)
			assert.Equal(t, c.msg, err.Error())
		})
	}
}

// The same attempt named twice is one attempt, and the result does not depend
// on the order the request names them in.
func TestNamedAttempts_NamesEachAttemptOnceInOneOrder(t *testing.T) {
	a, b := uuid.MustParse("00000000-0000-0000-0000-00000000000a"), uuid.MustParse("00000000-0000-0000-0000-00000000000b")
	want := []failuretext.AttemptRef{{TaskID: a, Attempt: 0}, {TaskID: a, Attempt: 2}, {TaskID: b, Attempt: 1}}

	forward, err := failuretext.NamedAttempts([]failuretext.AttemptRef{{TaskID: b, Attempt: 1}, {TaskID: a, Attempt: 2}, {TaskID: a}, {TaskID: b, Attempt: 1}})
	require.NoError(t, err)
	backward, err := failuretext.NamedAttempts([]failuretext.AttemptRef{{TaskID: a}, {TaskID: a, Attempt: 2}, {TaskID: b, Attempt: 1}, {TaskID: a}})
	require.NoError(t, err)

	assert.Equal(t, want, forward)
	assert.Equal(t, want, backward)
}

func TestAttemptRef_StringIsTaskSlashAttempt(t *testing.T) {
	ref := failuretext.AttemptRef{TaskID: uuid.MustParse("6f1c2a52-0d0e-4a39-9f53-8f2f4b7c1a10"), Attempt: 3}
	assert.Equal(t, "6f1c2a52-0d0e-4a39-9f53-8f2f4b7c1a10/3", ref.String())
}

func TestCheckEnded_NamesEveryAttemptThatHasNotEnded(t *testing.T) {
	ended := failuretext.AttemptState{Ref: failuretext.AttemptRef{TaskID: uuid.New()}, Status: run.AttemptFailed}
	require.NoError(t, failuretext.CheckEnded([]failuretext.AttemptState{
		ended,
		{Ref: failuretext.AttemptRef{TaskID: uuid.New()}, Status: run.AttemptSucceeded},
		{Ref: failuretext.AttemptRef{TaskID: uuid.New()}, Status: run.AttemptStopped},
	}))

	queued := failuretext.AttemptState{Ref: failuretext.AttemptRef{TaskID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), Attempt: 1}, Status: run.AttemptQueued}
	running := failuretext.AttemptState{Ref: failuretext.AttemptRef{TaskID: uuid.MustParse("00000000-0000-0000-0000-000000000002")}, Status: run.AttemptRunning}
	err := failuretext.CheckEnded([]failuretext.AttemptState{queued, ended, running})

	require.ErrorIs(t, err, failuretext.ErrNotEnded)
	var open *failuretext.AttemptsNotEndedError
	require.True(t, errors.As(err, &open))
	assert.Equal(t, []failuretext.AttemptState{queued, running}, open.Attempts)
	assert.Equal(t, "attempts that have not ended: 00000000-0000-0000-0000-000000000001/1 (queued), "+
		"00000000-0000-0000-0000-000000000002/0 (running); erase them once they end", err.Error())
}

func TestRunsNotEndedError_NamesTheRuns(t *testing.T) {
	id := uuid.MustParse("00000000-0000-0000-0000-0000000000aa")
	err := error(&failuretext.RunsNotEndedError{TenantID: "acme", RunIDs: []uuid.UUID{id}})
	require.ErrorIs(t, err, failuretext.ErrNotEnded)
	assert.Equal(t, "tenant acme has runs that have not ended: 00000000-0000-0000-0000-0000000000aa; erase it once they end", err.Error())

	more := &failuretext.RunsNotEndedError{TenantID: "acme", RunIDs: []uuid.UUID{id}, More: true}
	assert.Contains(t, more.Error(), "0000000000aa and more;")
}

func TestHoldingFailureText_KeepsTheAttemptsThatHoldText(t *testing.T) {
	holds := failuretext.AttemptState{Ref: failuretext.AttemptRef{TaskID: uuid.New()}, Status: run.AttemptFailed, HoldsFailureText: true}
	clean := failuretext.AttemptState{Ref: failuretext.AttemptRef{TaskID: uuid.New()}, Status: run.AttemptSucceeded}
	assert.Equal(t, []failuretext.AttemptRef{holds.Ref}, failuretext.HoldingFailureText([]failuretext.AttemptState{clean, holds}))
}
