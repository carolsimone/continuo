package ports

import (
	"context"
	"errors"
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
// disk does not hold.
var ErrLogNotFound = errors.New("the log is not found")

// LogSpool is the worker's own disk, which keeps a log while the customer's
// bucket cannot be written, until it can. Its keys are the bucket's.
type LogSpool interface {
	// Create starts the disk copy of the log at key, replacing any copy the
	// disk holds of it.
	Create(key string) (SpoolFile, error)
	// Open opens the complete disk copy of the log at key; ErrLogNotFound,
	// wrapped, when the disk holds none.
	Open(key string) (io.ReadCloser, error)
	// Remove deletes the disk copy of the log at key, complete or not; one
	// that is gone is no error.
	Remove(key string) error
	// Complete lists the keys of the complete copies the disk holds, and
	// removes every copy left incomplete, which a worker that stopped while it
	// wrote one leaves behind.
	Complete() ([]string, error)
}

// SpoolFile is one disk copy being written. It ends in Complete, which keeps
// it as the log's whole copy, or Discard, which deletes it.
type SpoolFile interface {
	io.Writer
	Complete() error
	Discard() error
}

// LogCopies writes the full log of every container of the worker's attempts
// into the customer's bucket as the container prints it.
type LogCopies interface {
	// Seen hands over what a read of the attempt's Job showed: every
	// container of the recipe that started, the worker's own stage steps
	// left out, gets its copy, once.
	Seen(ctx context.Context, attemptID, job string, obs attempt.Observation)
	// Copied waits until the copy of the attempt's container is done, or ctx
	// ends, and returns its address and whether it is complete in the bucket.
	// The address is empty for a container that has no copy.
	Copied(ctx context.Context, attemptID, container string) (location string, complete bool)
	// Release forgets the attempt once its record is sealed; a copy still
	// on the worker's disk goes on to the bucket.
	Release(attemptID string)
}

// Check is a check whose failure makes the worker not ready: it refuses every
// new Run as not_ready, naming the check and the problem.
type Check interface {
	// Name is the check's name in the worker's check results.
	Name() string
	// Problem says why the check fails, nil while it passes.
	Problem() error
	// Changed receives a value after Problem changes; at most one waits.
	Changed() <-chan struct{}
}

// BucketCheck is the name of the check of the customer's bucket (start-up
// check 6) in the worker's check results and on its /ready endpoint.
const BucketCheck = "log_bucket"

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
