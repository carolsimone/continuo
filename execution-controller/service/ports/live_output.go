package ports

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
)

// LiveOutputBuffer holds the live output of the attempts that run, for the
// people who watch them: per attempt, the pieces its containers' output
// came in, in the order it took them, each with a cursor. It keeps an
// attempt's latest output only, and forgets an attempt a while after its
// last piece.
type LiveOutputBuffer interface {
	// Held says what the buffer holds of the container of the attempt.
	Held(ctx context.Context, attempt uuid.UUID, container string) (model.OutputHeld, error)
	// Append takes one piece of the attempt's output. It takes a container's
	// start and end once, and of printed bytes only those past what it holds
	// of the container: a piece it holds whole is dropped, and one that
	// starts inside what it holds is cut to its new bytes.
	Append(ctx context.Context, attempt uuid.UUID, piece model.OutputPiece) error
	// Running names, in name order, the containers of the attempt whose start
	// the buffer holds and whose end it does not.
	Running(ctx context.Context, attempt uuid.UUID) ([]string, error)
	// Read returns, in order, the entries of the attempt after the cursor
	// after (from the first, when after is empty), at most 256.
	// When there is none, it waits up to wait for one, and returns none
	// when none came. A cursor that is no entry's form is ErrInvalidCursor.
	Read(ctx context.Context, attempt uuid.UUID, after string, wait time.Duration) ([]model.OutputEntry, error)
}

// ErrInvalidCursor is the error of a cursor that is no live buffer entry's.
var ErrInvalidCursor = errors.New("the cursor is no live output entry's")

// AttemptWatchReader reads, without locking a row, what a watch of an
// attempt's live output needs of the attempt and of its worker's lease, and
// which attempts a read of several attempts' live numbers names.
type AttemptWatchReader interface {
	// ProductionAttempt finds the production attempt of the task's attempt
	// number; found is false when there is none.
	ProductionAttempt(ctx context.Context, taskID uuid.UUID, attempt int) (a model.WatchedAttempt, found bool, err error)
	// ProductionAttempts finds the ids of the tenant's production attempts that
	// named names. One it does not hold, or that is another tenant's, is left
	// out.
	ProductionAttempts(ctx context.Context, tenantID string, named []model.TaskAttempt) (map[model.TaskAttempt]uuid.UUID, error)
	// Attempt reads the attempt of the id, of any mode; found is false when
	// there is none.
	Attempt(ctx context.Context, id uuid.UUID) (a model.WatchedAttempt, found bool, err error)
}
