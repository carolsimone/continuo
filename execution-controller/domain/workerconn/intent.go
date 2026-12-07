package workerconn

import (
	"errors"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
)

// RunIntent asks a worker to run one attempt with its recipe, creating its
// Job no later than StartBy. It is written with no number, in the
// transaction that hands the attempt to the worker, and gets its number when
// the execution-controller instance that holds the worker's lease sends it
// (Intent).
type RunIntent struct {
	Identity
	Attempt uuid.UUID
	StartBy time.Time
	Recipe  recipe.Recipe
}

// The kinds of intent, as worker_intents.kind holds them.
const (
	// IntentKindRun asks the worker to run an attempt with its recipe.
	IntentKindRun = "run"
	// IntentKindStop asks the worker to end an attempt: it deletes the
	// attempt's Job and waits until no pod of it can run again.
	IntentKindStop = "stop"
	// IntentKindClaim asks the worker to tell what it holds of an attempt, and
	// starts nothing.
	IntentKindClaim = "claim"
)

// Intent is one numbered intent of a worker, as the execution-controller
// instance that holds the worker's lease sends it. StartBy and Recipe are set
// for a Run and empty for every other kind.
type Intent struct {
	Identity
	Number  uint64
	Kind    string
	Attempt uuid.UUID
	StartBy time.Time
	Recipe  recipe.Recipe
}

// WithdrawnRunCancelled is why a Run intent is withdrawn before it was sent:
// its run was cancelled first.
const WithdrawnRunCancelled = "run_cancelled"

// ErrLeaseLost is the error, wrapped, of numbering intents for a lease this
// instance no longer holds at its epoch: a newer connection took it.
var ErrLeaseLost = errors.New("the worker's lease is no longer held at this epoch by this instance")

// Progress is what the worker reports it did for an attempt: it acted on the
// attempt's Run intent AcceptedIntent (zero when it reports something else),
// or one of the attempt's containers started running. DoneUpTo, when not
// zero, is the worker's "done up to". Snapshot is true for the progress of an
// attempt in the worker's snapshot, which lists the attempts the worker holds.
type Progress struct {
	Attempt        uuid.UUID
	AcceptedIntent uint64
	Running        *ContainerRunning
	DoneUpTo       uint64
	Snapshot       bool
}

// ContainerRunning is a container of an attempt that started running, Since
// that time; Main is true for the pod's main container.
type ContainerRunning struct {
	Container string
	Main      bool
	Since     time.Time
}
