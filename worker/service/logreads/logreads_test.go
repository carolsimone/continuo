package logreads_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/logreads"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// answers plays execution-controller's side of the answers to ReadLog: it
// keeps each answer by request. Its real counterpart is the connector's
// Deliver over grpccarrier, tested in grpccarrier against a fake
// execution-controller; a worker test cannot run execution-controller.
type answers struct {
	mu   sync.Mutex
	got  map[string]answer
	fail error
}

type answer struct {
	attempt, body, problem string
}

func (a *answers) AnswerRead(_ context.Context, attemptID, request string, body io.Reader, problem string) (string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fail != nil {
		return "", a.fail
	}
	a.got[request] = answer{attempt: attemptID, body: string(data), problem: problem}
	return "", nil
}

func newService(t *testing.T) (*logreads.Service, *logbuckettest.Fake, *spooltest.Fake, *answers) {
	t.Helper()
	bucket, spool, a := logbuckettest.NewFake(), spooltest.NewFake(), &answers{got: map[string]answer{}}
	return logreads.New(bucket, spool, slog.New(slog.DiscardHandler)), bucket, spool, a
}

func put(t *testing.T, bucket *logbuckettest.Fake, key, text string) {
	t.Helper()
	up, err := bucket.OpenUpload(context.Background(), key)
	require.NoError(t, err)
	_, err = up.Write([]byte(text))
	require.NoError(t, err)
	require.NoError(t, up.Close())
}

// A ReadLog of a log in the bucket is answered with the whole log.
func TestAReadIsAnsweredWithTheLogFromTheBucket(t *testing.T) {
	s, bucket, _, a := newService(t)
	put(t, bucket, "job-1/a-1/dbt-job.log", "the whole log\n")
	s.Read(t.Context(), protocol.ReadLog{Request: "r-1", Attempt: "a-1", Location: bucket.Location("job-1/a-1/dbt-job.log")}, a)
	assert.Equal(t, answer{attempt: "a-1", body: "the whole log\n"}, a.got["r-1"])
}

// A log still kept as a log backup in the worker's file folder, which the
// bucket does not hold whole yet, is read from the log backup.
func TestALogStillInALogBackupIsReadFromIt(t *testing.T) {
	s, bucket, spool, a := newService(t)
	f, err := spool.Create("job-1/a-1/dbt-job.log")
	require.NoError(t, err)
	_, err = f.Write([]byte("kept on the disk\n"))
	require.NoError(t, err)
	require.NoError(t, f.Complete())
	s.Read(t.Context(), protocol.ReadLog{Request: "r-1", Attempt: "a-1", Location: bucket.Location("job-1/a-1/dbt-job.log")}, a)
	assert.Equal(t, "kept on the disk\n", a.got["r-1"].body)
}

// A location outside the worker's bucket and prefix, and a log that is not
// there, are answered with the problem and no byte.
func TestAReadOfNoLogOfTheWorkersIsAnsweredWithItsProblem(t *testing.T) {
	s, bucket, _, a := newService(t)
	put(t, bucket, "job-1/a-1/dbt-job.log", "secret")
	s.Read(t.Context(), protocol.ReadLog{Request: "r-1", Attempt: "a-1", Location: "s3://another-bucket/continuo/job-1/a-1/dbt-job.log"}, a)
	assert.Equal(t, answer{attempt: "a-1",
		problem: `the log "s3://another-bucket/continuo/job-1/a-1/dbt-job.log" does not lie under the worker's log prefix`}, a.got["r-1"])

	s.Read(t.Context(), protocol.ReadLog{Request: "r-2", Attempt: "a-2", Location: bucket.Location("job-1/a-2/dbt-job.log")}, a)
	assert.Empty(t, a.got["r-2"].body)
	assert.Equal(t, "the customer's bucket holds no log at s3://acme-logs/continuo/job-1/a-2/dbt-job.log", a.got["r-2"].problem)
}
