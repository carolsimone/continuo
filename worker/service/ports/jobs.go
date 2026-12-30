package ports

import (
	"context"
	"errors"
	"io"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
)

// ErrNameTaken is the error, wrapped, of a Job name that is another task's or
// attempt's: a Job of it exists for them, or the worker still holds it for
// another attempt. The worker creates no Job of it.
var ErrNameTaken = errors.New("the Job name is another task's or attempt's")

// Jobs creates, reads and removes the Jobs of the attempts the worker runs,
// in its own cluster. It watches them and their pods, and keeps a copy of
// what the watch delivered, which Observe reads.
type Jobs interface {
	// Create creates the Job r describes for attempt, noting the Run intent
	// it acted on, and returns the Job as List describes it. A Job of the name
	// that carries the recipe's labels and was made for attempt was created
	// by an earlier Run of the attempt and is adopted (adopted is true, and held
	// is that Job); one that carries other labels, or was made for another
	// attempt, is ErrNameTaken. task names the attempt of a task the
	// Job runs, which Create notes on the Job, nil when it runs none. most is the
	// maximum Job size of the recipe's project, which memory kills raise the
	// Job's memory to at most (recipe.Job.MemoryKills); an adopted Job keeps the
	// size it was created with.
	Create(ctx context.Context, attempt string, intent uint64, r recipe.Recipe, task *protocol.TaskAttempt, most pkgmodel.JobAmounts) (held HeldJob, adopted bool, err error)
	// Adopt adopts for attempt the Job job describes, which the worker did not
	// create: a Job of job's name that carries no worker label, every label
	// job names and an active deadline. It notes on the Job the worker's
	// label and the attempt's notes (intent, the Claim the worker acts on, as
	// its intent, the Job's deadline as both its start timeout and its
	// deadline, and a stop on a start error), so the watch holds the Job and
	// List lists it from then on, and returns the Job as List describes it.
	// A Job it adopted for attempt already is adopted again, with the notes it
	// carries. adopted is false, and nothing is noted, when no such Job exists.
	Adopt(ctx context.Context, attempt string, intent uint64, job protocol.AdoptableJob) (held HeldJob, adopted bool, err error)
	// Observe returns what the watch's copy holds of the Job of the name and
	// every pod it created: the copy holds every change the watch delivered,
	// in order, so it is current once the change that woke the worker
	// arrived on Changes, and may lag Kubernetes by the changes still on
	// their way. It reads them live (ObserveLive) until the watch's first
	// list is done, and when the copy holds no Job of the name: one created
	// a moment ago that the watch has not delivered yet, one that is gone, or
	// one the watch leaves out.
	Observe(ctx context.Context, name string) (attempt.Observation, error)
	// ObserveLive reads the Job of the name and every pod it created from
	// Kubernetes itself, so it shows every change written so far: the read
	// to act on before a step that cannot be undone.
	ObserveLive(ctx context.Context, name string) (attempt.Observation, error)
	// Delete deletes the Job and, before it goes, every pod of it.
	Delete(ctx context.Context, name string) error
	// ReadLog opens the log of the container of the name, init or main, of
	// the Job's pod, which the caller reads as it goes and closes; a Job with
	// no pod has an empty log. The worker reads only its own stage steps'
	// logs this way: every container of the recipe has its pass
	// (LogCopies).
	ReadLog(ctx context.Context, name, container string) (io.ReadCloser, error)
	// Judge notes on the Job how the worker judged the attempt it is about to
	// end by deleting the Job.
	Judge(ctx context.Context, name string, j attempt.Judged) error
	// Seal writes the exit record on the Job.
	Seal(ctx context.Context, name string, rec attempt.Record) error
	// MarkStored notes on the Job when execution-controller stored its exit
	// record.
	MarkStored(ctx context.Context, name string, at time.Time) error
	JobLister
	// Changes receives the name of a Job whose Job or pods changed.
	Changes() <-chan string
}

// JobLister lists the Jobs the worker created or adopted.
type JobLister interface {
	// List returns every Job the worker created or adopted, with its notes.
	List(ctx context.Context) ([]HeldJob, error)
}

// HeldJob is one Job the worker created or adopted, as its notes and its pod
// template describe it.
type HeldJob struct {
	Name    string
	Attempt string
	// Run is the attempt's run, as the Job's run-id label names it
	// (recipe.RunLabel); empty when the Job carries none.
	Run string
	// Task names the attempt of a task the Job runs, nil when it runs none and for
	// a Job the worker adopted.
	Task *protocol.TaskAttempt
	// Intent is the intent the worker holds the Job for: the Run it created it
	// for, or the Claim it adopted it for.
	Intent    uint64
	CreatedAt time.Time
	// Limits are the Job's time limits; its machine timeout is zero for a Job
	// with no wait for a machine of its own: a dependents drop's, one the worker
	// adopted and one a worker that knew no machine timeout created.
	Limits           attempt.Limits
	StopOnStartError bool
	// SizeKey is where the sizes of the Job's containers came from when it was
	// created; empty for a Job the worker adopted.
	SizeKey jobsize.Key
	// MemoryLimitBytes is the memory limit of the main container of the Job's
	// recipe, as Kubernetes holds it; zero when that container has none.
	MemoryLimitBytes int64
	// Judged is how the worker judged the attempt before it deleted the Job
	// to end it, nil when it did not.
	Judged *attempt.Judged
	// Sealed is the exit record written on the Job, nil until one is.
	Sealed *attempt.Record
	// StoredAt is when execution-controller stored that record, nil until it
	// did.
	StoredAt *time.Time
	// Inputs are the files the recipe's stage-in step stages in, with whether
	// each is optional; none for a recipe that names no input.
	Inputs []recipe.File
	// Outputs are the files the recipe's stage-out step stages out, with
	// whether each is optional, the name it is stamped under and whether it
	// is an archive; none for a recipe that names no output.
	Outputs []recipe.File
}

// PodAddresses tells which pods may use the links of a Job.
type PodAddresses interface {
	// PodAddresses returns the IP address of every pod of the Job of the name
	// that has one.
	PodAddresses(ctx context.Context, job string) ([]string, error)
}

// Files moves the files of the worker's attempts between the worker and
// execution-controller, on the open connection. Every error is a transfer to
// try again; a refusal is execution-controller's answer, which trying again
// does not change.
type Files interface {
	Logs
	// Fetch asks for the input file of attempt, the id its recipe gives
	// it; have is the version of the copy the worker keeps of it, empty when
	// it keeps none. The caller closes the Body of an answer that has one.
	Fetch(ctx context.Context, attempt, file, have string) (Fetched, error)
	// DeliverOutput hands over the output file of attempt, with the stamps
	// the worker made of it, and returns where execution-controller stored
	// it, or its refusal.
	DeliverOutput(ctx context.Context, attempt, file string, body io.Reader, stamps []stamp.Made) (location, refused string, err error)
}

// Fetched is execution-controller's answer to Fetch. With none of Absent,
// Unchanged and Refused set, Body reads the file, Size bytes of it, at
// Version.
type Fetched struct {
	// Absent is true when no file is stored where execution-controller keeps
	// the input.
	Absent bool
	// Unchanged is true when the stored file is still the version the
	// request named.
	Unchanged bool
	// Refused is why execution-controller refused the request.
	Refused string
	// Version is the stored file's version, which changes whenever the file
	// does.
	Version string
	Size    uint64
	Body    io.ReadCloser
	// Stamp is the stamp kept beside the stored file, empty when none is; it
	// is set with Version, Unchanged included.
	Stamp string
}

// FileCache keeps, in the worker's file folder, the inputs that never change,
// each under its recipe's cache key, within a size limit that the copies
// being written count against too. It is safe for concurrent use.
type FileCache interface {
	// Open returns the copy kept under key, with its version; ok is false
	// when none is kept. The body can be read again from its start, and keeps
	// reading the copy it opened while a newer one replaces it. The caller
	// closes it.
	Open(key string) (body io.ReadSeekCloser, version string, ok bool, err error)
	// Keep stores body, size bytes, under key at version, replacing an
	// earlier copy: room for it is reserved within the limit first, the
	// copies used longest ago making room. A file larger than the limit is
	// ErrTooLargeToKeep, and one the copies being written leave no room for
	// ErrNoRoomNow, which keeps every copy, the earlier one under key too.
	Keep(key, version string, size int64, body io.Reader) error
	// Drop forgets the copy kept under key.
	Drop(key string) error
}

// Buffers hold an input the worker checks against its stamp before it serves
// it, for the one request that reads it.
type Buffers interface {
	// Buffer reads body, size bytes, and returns it, read from its start: a
	// small body held in memory, a larger one written into a file of its own
	// in the worker's file folder, whose room within the bytes the buffers there
	// may hold is reserved before the first byte and given back once it is
	// closed. A body larger than limit, or than all of those bytes, is
	// ErrTooLarge; one the buffers open now leave no room for is
	// ErrNoBufferRoomNow; one longer than size is an error.
	Buffer(body io.Reader, size, limit int64) (io.ReadSeekCloser, error)
}

// ErrStampMismatch is the error, wrapped, of an input whose link names a
// stamp it does not match: a file changed after the worker stamped it, one of
// another release or path, one stamped with another key, or one never
// stamped. The worker refuses it (stamp_mismatch), and trying again does not
// change that.
var ErrStampMismatch = errors.New("the file does not match its stamp")

// Refusals counts what the worker refuses, by the worker_refusal word of the
// rule: a Run it creates no Job for, and an input it refuses for its stamp.
type Refusals interface {
	Refused(rule pkgmodel.WorkerRefusal)
}

// ErrTooLargeToKeep is the error, wrapped, of a file larger than the
// FileCache's limit: the worker serves it without keeping a copy.
var ErrTooLargeToKeep = errors.New("the file is larger than the cache's limit")

// ErrNoRoomNow is the error, wrapped, of a copy the copies being written
// leave no room for: the worker serves the file without keeping it.
var ErrNoRoomNow = errors.New("no room in the cache while other copies are written")

// ErrNoBufferRoomNow is the error, wrapped, of an input the inputs buffered
// now leave no room for in the worker's file folder: trying again once one of
// them is closed may pass.
var ErrNoBufferRoomNow = errors.New("no room to buffer the input while other inputs are buffered")

// OutputSpool holds, in the worker's file folder, the outputs a stage-out step
// staged out, until the worker handed them to execution-controller. It is
// safe for concurrent use.
type OutputSpool interface {
	// Hold writes body as the output file of attempt, replacing an earlier
	// one; a body larger than limit is ErrTooLarge and nothing is held.
	Hold(attempt, file string, body io.Reader, limit int64) error
	// Open returns the output held for attempt; ok is false when none is.
	// The caller closes body.
	Open(attempt, file string) (body io.ReadCloser, ok bool, err error)
	// Release removes every output held for attempt.
	Release(attempt string) error
	// Attempts lists the attempts it holds outputs of.
	Attempts() ([]string, error)
}

// Logs hands execution-controller the failed-log copy of an attempt that
// ended.
type Logs interface {
	// DeliverLog hands over the failed-log copy of attempt, read from log as
	// it is sent, and returns where execution-controller stored it, or its
	// refusal; an error is a delivery to try again, with log opened again.
	DeliverLog(ctx context.Context, attempt string, log io.Reader) (location, refused string, err error)
}

// ErrFileAbsent is the error, wrapped, of an input no file is stored for.
var ErrFileAbsent = errors.New("no file is stored for the input")

// ErrFileUnavailable is the error, wrapped, of a file transfer the worker
// could not make now: execution-controller could not be reached, or the file
// could not be read or written. Trying again may pass.
var ErrFileUnavailable = errors.New("the file cannot be moved now")

// ErrTooLarge is the error, wrapped, of an output larger than the limit the
// OutputSpool was given, or of an input larger than the worker buffers to
// check its stamp: trying again does not change it.
var ErrTooLarge = errors.New("the file is larger than the limit")

// JobFiles serves the files of the worker's Jobs on its file port, for the
// pod at peer (an IP address) that holds the link token. Errors:
// filelink.ErrRefused and filelink.ErrExpired for a link the pod may not
// use, ErrFileAbsent for an input no file is stored for, ErrStampMismatch
// for an input that does not match the stamp its link names, ErrTooLarge for
// an output over the limit or an input too large to check against its stamp,
// and ErrFileUnavailable for a transfer to try again.
type JobFiles interface {
	// OpenInput returns the input file the link names; the caller closes it.
	OpenInput(ctx context.Context, token, peer string) (io.ReadCloser, error)
	// ReceiveOutput holds body as the output file the link names.
	ReceiveOutput(ctx context.Context, token, peer string, body io.Reader) error
}

// Outputs hands execution-controller the outputs of an attempt that ended.
type Outputs interface {
	// Store hands over every output of attempt the stage-out step staged
	// out, trying again until ctx ends, and returns, in the order of
	// outputs, what became of each one, leaving out an optional one the
	// containers did not write. printed is what the stage-out step
	// said of each file, which explains an output it did not stage out.
	// Store keeps what the worker holds, so a record built again finds the
	// outputs still there.
	Store(ctx context.Context, attempt string, outputs []recipe.File, printed []attempt.FileEnd) []attempt.FileEnd
	// Release removes what the worker holds of attempt's outputs, once its
	// exit record is sealed.
	Release(attempt string) error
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
