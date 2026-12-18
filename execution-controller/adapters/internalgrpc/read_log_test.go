package internalgrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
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
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, statuses{}, quiet, internalgrpc.WithLogReads(r.worker.reads))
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

// readAll reads the attempt number attempt of the rig's task to its end, as
// read does.
func (r readRig) readAll(t *testing.T, attempt int32) (*executionv1.ReadLogHeader, string, error) {
	t.Helper()
	return r.read(t, &executionv1.ReadLogRequest{TaskId: r.taskID.String(), Attempt: attempt})
}

// read reads the ReadLog call of req to its end, returning its header, its
// bytes and how it ended.
func (r readRig) read(t *testing.T, req *executionv1.ReadLogRequest) (*executionv1.ReadLogHeader, string, error) {
	t.Helper()
	call, err := r.client.ReadLog(t.Context(), req)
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

// A read by attempt id reads the log of a release check leg's node, which
// has no task of its own; an id that is no id is INVALID_ARGUMENT, and one
// execution-controller holds no attempt for NOT_FOUND.
func TestReadLogReadsALegNodesLogByItsAttemptID(t *testing.T) {
	r := serveReads(t)
	node := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", Status: pkgmodel.AttemptStatusSucceeded,
		WorkerUp: true, CustomerLog: "s3://acme-logs/continuo-logs/val-1/a-2/dbt-job.log", CustomerLogComplete: true}
	r.attempts.PutLegNode(t, "rel-1", "e2e_schema.orders", node)
	r.worker.answer = func(read workerconn.LogRead) {
		if read.Attempt != node.ID {
			return
		}
		_, _ = r.worker.reads.Answer(context.Background(), read.Worker, read.Request, "", strings.NewReader("the node's log\n"))
	}
	header, log, err := r.read(t, &executionv1.ReadLogRequest{AttemptId: node.ID.String()})
	require.NoError(t, err)
	assert.Equal(t, node.CustomerLog, header.GetLocation())
	assert.Equal(t, "the node's log\n", log)

	_, _, err = r.read(t, &executionv1.ReadLogRequest{AttemptId: "not-an-id"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, _, err = r.read(t, &executionv1.ReadLogRequest{AttemptId: uuid.NewString()})
	assert.Equal(t, codes.NotFound, status.Code(err))
}
