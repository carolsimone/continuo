package ports

import (
	"context"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// LiveNumbers sends the live numbers of the worker's attempts to
// execution-controller while their pods run, for the people who watch an attempt
// live. The owner of the attempts tells it the numbers each time a pod told new
// ones (Told) and when the worker no longer holds the attempt (Release). Nothing is
// told of an attempt after its Release. livenumberstest holds its contract and its
// fake.
type LiveNumbers interface {
	// Told hands over the numbers the attempt's pod told last. They take the place of
	// older ones that still wait to be sent. It never waits.
	Told(attemptID string, numbers model.LiveNumbers)
	// Release sends no numbers of the attempt any more.
	Release(attemptID string)
}

// NumbersSender opens Numbers calls to execution-controller on the open
// connection (Connector.OpenNumbers).
type NumbersSender interface {
	// OpenNumbers opens the Numbers call of an attempt, and returns why
	// execution-controller refuses it, empty when it takes it. It fails when no
	// connection is open or the call breaks before the answer.
	OpenNumbers(ctx context.Context, attemptID string) (call NumbersCall, refused string, err error)
}

// NumbersCall is one open Numbers call.
type NumbersCall interface {
	// Send sends numbers, which take the place of the ones sent before.
	Send(numbers model.LiveNumbers) error
	// Close abandons the call.
	Close()
}
