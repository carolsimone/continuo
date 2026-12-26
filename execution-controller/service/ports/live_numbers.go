package ports

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
)

// LiveNumbersStore holds the live numbers of the attempts that run, for the people
// who watch them: the newest ones of each attempt only. It forgets an attempt a
// while after the last numbers it took of it.
type LiveNumbersStore interface {
	// Keep puts numbers in the place of the ones it holds of the attempt. Numbers
	// that leave out the query list (SameQueries) keep the list it holds; when it
	// holds none, Keep takes nothing and returns ErrNoQueryList.
	Keep(ctx context.Context, attempt uuid.UUID, numbers model.KeptNumbers) error
	// Read returns the numbers it holds of the attempt, with their query list; found
	// is false when it holds none.
	Read(ctx context.Context, attempt uuid.UUID) (numbers model.KeptNumbers, found bool, err error)
}

// ErrNoQueryList is the error of numbers that leave out a query list the store does
// not hold.
var ErrNoQueryList = errors.New("the store holds no query list of the attempt")
