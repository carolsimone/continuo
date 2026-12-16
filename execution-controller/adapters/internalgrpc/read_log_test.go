package internalgrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

const bucketLog = "s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log"

// workerAnswers plays the instance that holds the worker's connection: each
// read it is handed, the worker answers with answer.
type workerAnswers struct {
	reads  *logreads.Service
	answer func(r workerconn.LogRead)
}

func (w *workerAnswers) ReadLog(r workerconn.LogRead) bool {
	go w.answer(r)
	return true
}

type readRig struct {
	client   executionv1.WorkerQueryClient
	attempts *fakes.FakeAttemptWatchReader
	worker   *workerAnswers
	taskID   uuid.UUID
	attempt  model.WatchedAttempt
}

func serveReads(t *testing.T) readRig {
	t.Helper()
	quiet := slog.New(slog.DiscardHandler)
	relay := fakes.NewFakeLogReadRelay(time.Minute)
	r := readRig{attempts: fakes.NewFakeAttemptWatchReader(), taskID: uuid.New(), worker: &workerAnswers{}}
	r.attempt = model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusSucceeded,
		WorkerUp: true, CustomerLog: bucketLog, CustomerLogComplete: true}
	r.attempts.Put(t, r.taskID, 0, r.attempt)
	r.worker.reads = logreads.New(logreads.Config{AnswerWait: 200 * time.Millisecond, ReadWait: 20 * time.Millisecond}, relay, r.attempts,
		r.worker, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = relay.Requests(ctx, r.worker.reads.Take) }()
	time.Sleep(10 * time.Millisecond)
	srv, err := internalgrpc.NewServer("127.0.0.1:0", statuses{}, quiet, internalgrpc.WithLogReads(r.worker.reads))
	require.NoError(t, err)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer scancel()
		_ = srv.Shutdown(sctx)
	})
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	r.client = executionv1.NewWorkerQueryClient(conn)
	return r
}

// readAll reads a ReadLog call to its end, returning its header, its bytes
// and how it ended.
func (r readRig) readAll(t *testing.T, attempt int32) (*executionv1.ReadLogHeader, string, error) {
	t.Helper()
	call, err := r.client.ReadLog(t.Context(), &executionv1.ReadLogRequest{TaskId: r.taskID.String(), Attempt: attempt})
	require.NoError(t, err)
	var header *executionv1.ReadLogHeader
	var b strings.Builder
	for {
		m, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return header, b.String(), nil
		}
		if err != nil {
			return header, b.String(), err
		}
		if h := m.GetHeader(); h != nil {
			header = h
		}
		b.Write(m.GetData())
	}
}

// A read of a succeeded attempt's log sends its header, then the log the
// worker sends.
func TestReadLogSendsTheHeaderThenTheWorkersLog(t *testing.T) {
	r := serveReads(t)
	r.worker.answer = func(read workerconn.LogRead) {
		_, _ = r.worker.reads.Answer(context.Background(), read.Worker, read.Request, "", strings.NewReader("the whole log\n"))
	}
	header, log, err := r.readAll(t, 0)
	require.NoError(t, err)
	assert.Equal(t, "w1", header.GetWorkerId())
	assert.True(t, header.GetWorkerUp())
	assert.Equal(t, bucketLog, header.GetLocation())
	assert.True(t, header.GetComplete())
	assert.Equal(t, "the whole log\n", log)
}

// With the worker offline only the header goes, naming the log's place.
func TestReadLogWithTheWorkerOfflineSendsOnlyTheHeader(t *testing.T) {
	r := serveReads(t)
	r.attempt.WorkerUp = false
	r.attempts.Set(r.attempt)
	header, log, err := r.readAll(t, 0)
	require.NoError(t, err)
	assert.False(t, header.GetWorkerUp())
	assert.Equal(t, bucketLog, header.GetLocation())
	assert.Empty(t, log)
}

// Each failure has its own code: no attempt, no log in the bucket, a worker
// that cannot send the log, and one that does not answer.
func TestReadLogAnswersEachFailureWithItsCode(t *testing.T) {
	r := serveReads(t)
	_, _, err := r.readAll(t, 4)
	assert.Equal(t, codes.NotFound, status.Code(err))

	r.worker.answer = func(read workerconn.LogRead) {
		_, _ = r.worker.reads.Answer(context.Background(), read.Worker, read.Request, "the customer's bucket holds no log", nil)
	}
	_, _, err = r.readAll(t, 0)
	assert.Equal(t, codes.Aborted, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "the customer's bucket holds no log")

	r.worker.answer = func(workerconn.LogRead) {}
	_, _, err = r.readAll(t, 0)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))

	r.attempt.CustomerLog = ""
	r.attempts.Set(r.attempt)
	_, _, err = r.readAll(t, 0)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))

	call, err := r.client.ReadLog(t.Context(), &executionv1.ReadLogRequest{TaskId: "not-an-id"})
	require.NoError(t, err)
	_, err = call.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
