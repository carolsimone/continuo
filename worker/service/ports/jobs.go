package ports

import (
	"context"
	"errors"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// ErrNameTaken is the error, wrapped, of a Job a recipe names that exists
// for another task or attempt: the worker creates none.
var ErrNameTaken = errors.New("a Job of the name exists for another task or attempt")

// Jobs creates, reads and removes the Jobs of the attempts the worker runs,
// in its own cluster, with live reads.
type Jobs interface {
	// Create creates the Job r describes for attempt, noting the Run intent
	// it acted on, and returns when the Job was created. A Job of the name
	// that carries the recipe's labels was created by an earlier Run of the
	// attempt and is adopted (adopted is true, createdAt its own creation);
	// one that carries others is ErrNameTaken.
	Create(ctx context.Context, attempt string, intent uint64, r recipe.Recipe) (createdAt time.Time, adopted bool, err error)
	// Observe reads the Job of the name and every pod it created.
	Observe(ctx context.Context, name string) (attempt.Observation, error)
	// Delete deletes the Job and, before it goes, every pod of it.
	Delete(ctx context.Context, name string) error
	// ReadLog reads the log of the container of the name, init or main, of
	// the Job's pod; complete is false when some of it could not be read.
	ReadLog(ctx context.Context, name, container string) (log string, complete bool, err error)
	// Judge notes on the Job how the worker judged the attempt it is about to
	// end by deleting the Job.
	Judge(ctx context.Context, name string, j attempt.Judged) error
	// Seal writes the exit record on the Job.
	Seal(ctx context.Context, name string, rec attempt.Record) error
	// MarkStored notes on the Job when execution-controller stored its exit
	// record.
	MarkStored(ctx context.Context, name string, at time.Time) error
	// List returns every Job the worker created, with its notes.
	List(ctx context.Context) ([]HeldJob, error)
	// Changes receives the name of a Job whose Job or pods changed.
	Changes() <-chan string
}

// HeldJob is one Job the worker created, as its notes describe it.
type HeldJob struct {
	Name    string
	Attempt string
	// Run is the attempt's run, as the Job's run-id label names it
	// (recipe.RunLabel); empty when the Job carries none.
	Run string
	// Intent is the Run intent the worker created the Job for.
	Intent           uint64
	CreatedAt        time.Time
	StartTimeout     time.Duration
	Deadline         time.Duration
	StopOnStartError bool
	// Judged is how the worker judged the attempt before it deleted the Job
	// to end it, nil when it did not.
	Judged *attempt.Judged
	// Sealed is the exit record written on the Job, nil until one is.
	Sealed *attempt.Record
	// StoredAt is when execution-controller stored that record, nil until it
	// did.
	StoredAt *time.Time
}

// Files hands execution-controller the files the worker holds for its
// attempts.
type Files interface {
	// DeliverLog hands over the log of attempt and returns where
	// execution-controller stored it (empty for an empty log). refused is
	// execution-controller's refusal; an error is a delivery to try again.
	DeliverLog(ctx context.Context, attempt, log string) (location, refused string, err error)
}

// Attempts owns the attempts the worker runs, for the connector: it takes
// the intents the connector receives, keeps the worker's "done up to", lists
// every attempt it holds and hands the connector the progress and exit
// records to send.
type Attempts interface {
	// DoneUpTo is the "done up to" the worker states in Hello.
	DoneUpTo() uint64
	// Welcomed takes the "done up to" execution-controller saved, from
	// Welcome.
	Welcomed(saved uint64)
	// Snapshot lists every attempt the worker holds, with the exit records
	// that wait to be stored, ending with SnapshotDone: the connector sends it
	// after Welcome, ahead of everything else.
	Snapshot() []protocol.Outgoing
	// Take queues an intent at a current epoch, to act on in number order.
	Take(ctx context.Context, in protocol.Intent) error
	// Stored takes execution-controller's answer that it stored an exit
	// record.
	Stored(es protocol.ExitStored)
	// Out receives the messages to send while a connection is open.
	Out() <-chan protocol.Outgoing
}
