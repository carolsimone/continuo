// Package failed-log erasure holds the rules of run-controller's part of the failed-log
// failed-log erasure: what an attempt's failure text is, how a request to erase a person's data names
// its attempts, and when run-controller refuses one. The failure text of an
// attempt is its failure message and the addresses of its log and its result
// block; a failed-log erasure removes all three for good and leaves every other fact
// of the attempt, its status and failure class among them.
package failuretext

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// ErrInvalid marks a request run-controller refuses before it reads anything:
// one with no reason, or with a malformed attempt reference. The error's
// message is the reason alone, fit to show the admin.
var ErrInvalid = errors.New("invalid failed-log request to erase a person's data")

// ErrNotEnded marks a request refused because work it would erase the
// failure text of has not ended: a run of the tenant, or a named attempt.
// The error's message names what still runs.
var ErrNotEnded = errors.New("work of the failed-log erasure has not ended")

// invalidRequest is an ErrInvalid whose message is its reason.
type invalidRequest struct{ reason string }

func (e invalidRequest) Error() string        { return e.reason }
func (e invalidRequest) Is(target error) bool { return target == ErrInvalid }

func invalid(format string, args ...any) error {
	return invalidRequest{reason: fmt.Sprintf(format, args...)}
}

// Reason returns reason without its surrounding spaces, the reason an
// failed-log erasure records, or ErrInvalid when nothing is left: every failed-log erasure says
// why it was asked for.
func Reason(reason string) (string, error) {
	trimmed := strings.TrimSpace(reason)
	if trimmed == "" {
		return "", invalid("reason is required")
	}
	return trimmed, nil
}

// AttemptRef names one attempt: the task it is a try at, and its number,
// counted from 0.
type AttemptRef struct {
	TaskID  uuid.UUID
	Attempt int32
}

// String renders the reference as an admin writes it: "<task id>/<attempt>".
func (r AttemptRef) String() string { return fmt.Sprintf("%s/%d", r.TaskID, r.Attempt) }

// Compare orders references by task id, byte by byte as Postgres orders a
// uuid, then by attempt number.
func (r AttemptRef) Compare(o AttemptRef) int {
	if c := bytes.Compare(r.TaskID[:], o.TaskID[:]); c != 0 {
		return c
	}
	switch {
	case r.Attempt < o.Attempt:
		return -1
	case r.Attempt > o.Attempt:
		return 1
	}
	return 0
}

// NamedAttempts checks the attempts a request names and returns each once,
// ordered by AttemptRef.Compare. It returns ErrInvalid for an empty list, a
// nil task id or a negative attempt number.
func NamedAttempts(refs []AttemptRef) ([]AttemptRef, error) {
	if len(refs) == 0 {
		return nil, invalid("attempts must name at least one attempt")
	}
	out := make([]AttemptRef, 0, len(refs))
	for i, r := range refs {
		if r.TaskID == uuid.Nil {
			return nil, invalid("attempts[%d]: task_id is required", i)
		}
		if r.Attempt < 0 {
			return nil, invalid("attempts[%d]: attempt %d is negative; attempts are counted from 0", i, r.Attempt)
		}
		out = append(out, r)
	}
	slices.SortFunc(out, AttemptRef.Compare)
	return slices.Compact(out), nil
}

// AttemptState is a named attempt as run-controller holds it: its status and
// whether it holds failure text.
type AttemptState struct {
	Ref              AttemptRef
	Status           run.AttemptStatus
	HoldsFailureText bool
}

// RunsNotEndedError refuses the failed-log erasure of a whole tenant while runs of it
// have not ended. RunIDs are the oldest of them; More is true when the
// tenant has others besides.
type RunsNotEndedError struct {
	TenantID string
	RunIDs   []uuid.UUID
	More     bool
}

func (e *RunsNotEndedError) Error() string {
	ids := make([]string, 0, len(e.RunIDs))
	for _, id := range e.RunIDs {
		ids = append(ids, id.String())
	}
	more := ""
	if e.More {
		more = " and more"
	}
	return fmt.Sprintf("tenant %s has runs that have not ended: %s%s; erase it once they end",
		e.TenantID, strings.Join(ids, ", "), more)
}

// Is matches ErrNotEnded.
func (e *RunsNotEndedError) Is(target error) bool { return target == ErrNotEnded }

// AttemptsNotEndedError refuses the failed-log erasure of named attempts while any of
// them has not ended.
type AttemptsNotEndedError struct {
	Attempts []AttemptState
}

func (e *AttemptsNotEndedError) Error() string {
	parts := make([]string, 0, len(e.Attempts))
	for _, a := range e.Attempts {
		parts = append(parts, fmt.Sprintf("%s (%s)", a.Ref, a.Status))
	}
	return fmt.Sprintf("attempts that have not ended: %s; erase them once they end", strings.Join(parts, ", "))
}

// Is matches ErrNotEnded.
func (e *AttemptsNotEndedError) Is(target error) bool { return target == ErrNotEnded }

// CheckEnded returns an *AttemptsNotEndedError naming, in the order given,
// every attempt of states that has not ended, and nil when all have.
func CheckEnded(states []AttemptState) error {
	var open []AttemptState
	for _, s := range states {
		if !s.Status.IsFinal() {
			open = append(open, s)
		}
	}
	if len(open) == 0 {
		return nil
	}
	return &AttemptsNotEndedError{Attempts: open}
}

// HoldingFailureText returns, in the order given, the attempts of states
// that hold failure text: the ones a failed-log erasure changes.
func HoldingFailureText(states []AttemptState) []AttemptRef {
	var out []AttemptRef
	for _, s := range states {
		if s.HoldsFailureText {
			out = append(out, s.Ref)
		}
	}
	return out
}
