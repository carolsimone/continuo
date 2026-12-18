package connector_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/logreads"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newBucket returns the worker's bucket copy service over the fake bucket,
// running until the test ends.
func newBucket(t *testing.T, bucket *logbuckettest.Fake) *bucketlogs.Service {
	t.Helper()
	s := bucketlogs.New(bucketlogs.Config{CheckEvery: 10 * time.Millisecond, RetryWait: 10 * time.Millisecond},
		logfollowertest.New(), bucket, spooltest.NewFake(), spooltest.NewFake(), slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return s
}

// While the customer's bucket cannot be written, the worker reports itself
// not ready, naming the check log_bucket, in its Hello and as soon as the
// check fails; once the bucket takes writes again it reports itself ready.
func TestABucketThatCannotBeWrittenMakesTheWorkerNotReady(t *testing.T) {
	bucket := logbuckettest.NewFake()
	bucket.Break(errors.New("AccessDenied"))
	check := newBucket(t, bucket)
	require.Eventually(t, func() bool {
		p := check.Problem()
		return p != nil && strings.Contains(p.Error(), "AccessDenied")
	}, 5*time.Second, time.Millisecond, "the first check ran and failed")
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler), connector.WithBucketCheck(check))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	assert.False(t, hello.Ready)
	assert.Equal(t, "log_bucket", hello.FailedCheck)

	bucket.Mend()
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the bucket that takes writes again is reported")
	assert.True(t, c.Ready)
	assert.Empty(t, c.FailedCheck)
}

// A ReadLog execution-controller sends is answered with the log from the
// customer's bucket, on the connection, naming the request.
func TestAReadLogIsAnsweredWithTheLogFromTheBucket(t *testing.T) {
	bucket := logbuckettest.NewFake()
	up, err := bucket.OpenUpload(context.Background(), "job-1/a-1/dbt-job.log")
	require.NoError(t, err)
	_, err = io.Copy(up, strings.NewReader("the whole log\n"))
	require.NoError(t, err)
	require.NoError(t, up.Close())
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithLogReads(logreads.New(bucket, spooltest.NewFake(), slog.New(slog.DiscardHandler))))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	s.incoming <- protocol.Incoming{ReadLog: &protocol.ReadLog{Request: "r-1", Attempt: "a-1",
		Location: bucket.Location("job-1/a-1/dbt-job.log")}}
	require.Eventually(t, func() bool { _, ok := s.read("r-1"); return ok }, 5*time.Second, time.Millisecond)
	got, _ := s.read("r-1")
	assert.Equal(t, "a-1: the whole log\n", got)
}
