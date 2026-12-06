package workerconn

import (
	"errors"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
)

// RunIntent asks a worker to run one attempt with its recipe, creating its
// Job no later than StartBy. It is written with no number, in the
// transaction that hands the attempt to the worker, and gets its Number when
// the execution-controller instance that holds the worker's lease sends it.
type RunIntent struct {
	Identity
	Number  uint64
	Attempt uuid.UUID
	StartBy time.Time
	Recipe  recipe.Recipe
}

// IntentKindRun is the kind of a Run intent, as worker_intents.kind holds it.
const IntentKindRun = "run"

// WithdrawnRunCancelled is why a Run intent is withdrawn before it was sent:
// its run was cancelled first.
const WithdrawnRunCancelled = "run_cancelled"

// ErrLeaseLost is the error, wrapped, of numbering intents for a lease this
// instance no longer holds at its epoch: a newer connection took it.
var ErrLeaseLost = errors.New("the worker's lease is no longer held at this epoch by this instance")

// Progress is what the worker reports it did for an attempt: it acted on the
// attempt's Run intent AcceptedIntent (zero when it reports something else),
// or one of the attempt's containers started running. DoneUpTo, when not
// zero, is the worker's "done up to".
type Progress struct {
	Attempt        uuid.UUID
	AcceptedIntent uint64
	Running        *ContainerRunning
	DoneUpTo       uint64
}

// ContainerRunning is a container of an attempt that started running, Since
// that time; Main is true for the pod's main container.
type ContainerRunning struct {
	Container string
	Main      bool
	Since     time.Time
}
