package ports

import (
	"context"
	"errors"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"io"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// LogBucket is the customer's bucket, which holds the full log of every
// container the worker's attempts run. Its keys are relative to the worker's
// log prefix in the bucket (WORKER_LOG_PREFIX), which the adapter adds.
type LogBucket interface {
	// Location is the address of the object at key, as the exit record names
	// it: s3://<bucket>/<prefix>/<key>.
	Location(key string) string
	// KeyOf returns the key of the object at location, and false when
	// location does not lie under the worker's prefix in its bucket: the
	// worker reads no other object.
	KeyOf(location string) (string, bool)
	// OpenUpload opens the upload of the object at key, which goes up in
	// parts as it is written and lands whole once closed.
	OpenUpload(ctx context.Context, key string) (LogUpload, error)
	// Read opens the object at key; ErrLogNotFound, wrapped, when there is
	// none.
	Read(ctx context.Context, key string) (io.ReadCloser, error)
	// Check writes a small object into the bucket and deletes it, and fails,
	// saying why, when either step fails.
	Check(ctx context.Context) error
}

// LogUpload is one upload into the customer's bucket. It ends in Close, which
// lands the object, or Abort, which discards it; Abort after a Close that
// succeeded does nothing.
type LogUpload interface {
	io.Writer
	Close() error
	Abort() error
}

// ErrLogNotFound is the error, wrapped, of a log the bucket or the worker's
// file folder does not hold.
var ErrLogNotFound = errors.New("the log is not found")

// LogSpool is a folder of logs in the worker's file folder. The worker keeps
// two: the log backup of each log it follows, written from the log's first
// byte as the follow reads it and kept until the customer's bucket holds the
// log, and the failed-log copy of each log it follows, until the attempt's
// exit record is sealed. Its keys are the bucket's.
type LogSpool interface {
	// Create starts the copy of the log at key, which replaces any copy the
	// folder holds of it once complete.
	Create(key string) (SpoolFile, error)
	// Open opens the complete copy of the log at key; ErrLogNotFound,
	// wrapped, when the folder holds none.
	Open(key string) (io.ReadCloser, error)
	// Remove deletes the complete copy of the log at key; one that is gone
	// is no error, and a new copy of the key that is still written is left
	// to its writer, which completes or discards it.
	Remove(key string) error
	// Complete lists the keys of the complete copies the folder holds, and
	// removes every copy left incomplete, which a worker that stopped while it
	// wrote one leaves behind.
	Complete() ([]string, error)
}

// SpoolFile is one copy of a log being written. It ends in Complete, which
// keeps it as the log's whole copy, or Discard, which deletes it.
type SpoolFile interface {
	io.Writer
	Complete() error
	Discard() error
}

// LogCopies writes the full log of every container of the worker's attempts
// into the customer's bucket as the container prints it, in one pass over
// the log that also finds what the exit record carries of it
// (attempt.Printed) and writes its failed-log copy in the worker's file folder.
// The follow writes each log into its log backup in the file folder too,
// which is deleted once the bucket holds the log, so a log the bucket refuses
// goes to it later from there and is never read again because of it.
type LogCopies interface {
	// Seen hands over what a read of the attempt's Job showed: every
	// container of the recipe that started, the worker's own stage steps
	// left out, gets its pass, once.
	Seen(ctx context.Context, attemptID, job string, obs attempt.Observation)
	// Passed waits until the pass over the log of the attempt's container
	// ended, or ctx ends, and returns what it found, with Complete false: the
	// bucket may not hold the full log yet. Its Location is empty for a
	// container that has no pass.
	Passed(ctx context.Context, attemptID, container string) FullLog
	// Copied waits until the pass over the log of the attempt's container
	// ended and the bucket holds its full log, or ctx ends, and returns what
	// the pass found and whether the bucket holds the full log whole: the
	// pass read the log to its end, and the bucket holds every byte it read.
	Copied(ctx context.Context, attemptID, container string) FullLog
	// PassOver runs a pass over log, the log of a container of the
	// attempt's Job that the worker does not follow (a stage step's), to
	// its end, writes its failed-log copy in the worker's file folder,
	// which OpenFailedCopy opens, and returns what it found; the bucket
	// holds no full log of it.
	PassOver(ctx context.Context, attemptID, job, container string, log io.Reader) FullLog
	// OpenFailedCopy opens the failed-log copy the pass over the log of the
	// attempt's container wrote in the worker's file folder; ErrLogNotFound,
	// wrapped, when the file folder holds none.
	OpenFailedCopy(attemptID, container string) (io.ReadCloser, error)
	// Release forgets the attempt once its record is sealed and deletes
	// its failed-log copies; a log backup still in the worker's file
	// folder goes on to the bucket.
	Release(attemptID string)
}

// FullLog is what the pass over the full log of one container found.
type FullLog struct {
	// Location is the full log's address in the customer's bucket, empty for
	// a container that has no pass.
	Location string
	// Complete is whether the bucket holds the full log whole: the pass
	// read the log to its end, and the bucket holds every byte it read.
	Complete bool
	// ReadToEnd is whether the pass read the log to its end: false for a log
	// that was gone or rotated before it was read, whose last read went on
	// failing, or whose pass did not end in time.
	ReadToEnd bool
	// Printed is what the pass found for the exit record; zero for a pass
	// that did not end in time.
	Printed attempt.Printed
}

// Check is a check that runs again and again beside the start-up checks. The
// check of the customer's bucket (log_bucket) and the one of the worker's file
// folder (file_folder) make the worker not ready whenever they fail: it refuses
// every new Run as not_ready, naming the check and the problem. The node
// telemetry check (node_telemetry) never does.
type Check interface {
	// Result is the check's last result.
	Result() checks.Result
	// Changed receives a value after Result passes or fails, or its problem
	// changes, and after a run RunAgain asked for; at most one waits. A run
	// that changes none of them may leave its new time to the next report.
	Changed() <-chan struct{}
	// RunAgain runs the check again now: a person asked for it on the
	// worker page.
	RunAgain()
}

// LogReads answers execution-controller's ReadLog: it sends the full log of
// one attempt from the customer's bucket with answer.
type LogReads interface {
	Read(ctx context.Context, read protocol.ReadLog, answer LogReader)
}

// LogReader hands execution-controller the log a ReadLog asked for, on the
// open connection (Connector.AnswerRead).
type LogReader interface {
	// AnswerRead sends body as the answer to the read request of attempt,
	// or, when problem is set, why the log cannot be sent; it returns
	// execution-controller's refusal, or an error for an answer that did
	// not go.
	AnswerRead(ctx context.Context, attemptID, request string, body io.Reader, problem string) (refused string, err error)
}
