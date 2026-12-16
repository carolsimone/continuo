package logreads_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

var acme = workerconn.Identity{TenantID: "acme", WorkerID: "worker"}

const location = "s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log"

// connections plays the connections this instance holds: the ReadLogs it
// would send each worker. Its real counterpart is workerconn.Sessions, whose
// own tests hold it to the same; a read reaches the worker in the e2e suite.
type connections struct {
	mu    sync.Mutex
	held  map[workerconn.Identity]bool
	sent  []workerconn.LogRead
	reads chan workerconn.LogRead
}

func (c *connections) ReadLog(r workerconn.LogRead) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held[r.Worker] {
		return false
	}
	c.sent = append(c.sent, r)
	c.reads <- r
	return true
}

type rig struct {
	svc      *logreads.Service
	attempts *fakes.FakeAttemptWatchReader
	conns    *connections
	taskID   uuid.UUID
	attempt  model.WatchedAttempt
}

func newRig(t *testing.T) rig {
	t.Helper()
	relay := fakes.NewFakeLogReadRelay(time.Minute)
	r := rig{attempts: fakes.NewFakeAttemptWatchReader(), taskID: uuid.New(),
		conns: &connections{held: map[workerconn.Identity]bool{acme: true}, reads: make(chan workerconn.LogRead, 4)}}
	r.svc = logreads.New(logreads.Config{AnswerWait: 300 * time.Millisecond, ReadWait: 20 * time.Millisecond}, relay, r.attempts, r.conns,
		slog.New(slog.DiscardHandler))
	r.attempt = model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "worker", Status: pkgmodel.AttemptStatusSucceeded,
		WorkerUp: true, CustomerLog: location, CustomerLogComplete: true}
	r.attempts.Put(t, r.taskID, 0, r.attempt)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = relay.Requests(ctx, r.svc.Take); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	time.Sleep(10 * time.Millisecond) // the listener is in place
	return r
}

// read reads the attempt's log as a person would, and returns what was sent.
func (r rig) read(t *testing.T) ([]logreads.Event, error) {
	t.Helper()
	var got []logreads.Event
	err := r.svc.Read(t.Context(), r.taskID, 0, func(e logreads.Event) error {
		got = append(got, e)
		return nil
	})
	return got, err
}

// worker answers the next ReadLog it is sent with answer.
func (r rig) worker(t *testing.T, answer func(read workerconn.LogRead)) {
	t.Helper()
	go func() {
		select {
		case read := <-r.conns.reads:
			answer(read)
		case <-time.After(5 * time.Second):
		}
	}()
}

func data(events []logreads.Event) string {
	var b strings.Builder
	for _, e := range events {
		b.Write(e.Data)
	}
	return b.String()
}

// A read of a succeeded attempt's log asks the worker, through the instance
// that holds its connection, and passes on every byte it answers, in order,
// after a header that names the log's place.
func TestAReadPassesOnTheLogTheWorkerSends(t *testing.T) {
	r := newRig(t)
	whole := strings.Repeat("a line of the log\n", 50000)
	r.worker(t, func(read workerconn.LogRead) {
		assert.Equal(t, r.attempt.ID, read.Attempt)
		assert.Equal(t, location, read.Location)
		refused, err := r.svc.Answer(context.Background(), acme, read.Request, "", strings.NewReader(whole))
		assert.NoError(t, err)
		assert.Empty(t, refused)
	})
	got, err := r.read(t)
	require.NoError(t, err)
	require.NotEmpty(t, got)
	require.NotNil(t, got[0].Header)
	assert.Equal(t, logreads.Header{WorkerID: "worker", Location: location, Complete: true, WorkerUp: true}, *got[0].Header)
	assert.Equal(t, whole, data(got))
}

// With the worker offline, the read sends only the header, which names the
// worker as offline and the log's place in the customer's bucket.
func TestAReadWithTheWorkerOfflineNamesTheLogsPlace(t *testing.T) {
	r := newRig(t)
	r.attempt.WorkerUp = false
	r.attempts.Set(r.attempt)
	got, err := r.read(t)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, logreads.Header{WorkerID: "worker", Location: location, Complete: true}, *got[0].Header)
	assert.Empty(t, r.conns.sent, "no worker is asked")
}

// The worker's problem ends the read with it; a worker that never answers
// ends it once the answer wait passed.
func TestAReadEndsWithTheWorkersProblemOrItsSilence(t *testing.T) {
	r := newRig(t)
	r.worker(t, func(read workerconn.LogRead) {
		_, err := r.svc.Answer(context.Background(), acme, read.Request, "the customer's bucket holds no log at "+location, strings.NewReader(""))
		assert.NoError(t, err)
	})
	_, err := r.read(t)
	assert.ErrorIs(t, err, logreads.ErrWorkerProblem)
	assert.ErrorContains(t, err, "the customer's bucket holds no log at "+location)

	_, err = r.read(t)
	assert.ErrorIs(t, err, logreads.ErrNoAnswer)
}

// An attempt the port holds nothing of is not found, and one whose record
// named no log in the customer's bucket has no log to read.
func TestAReadOfNoLogIsRefused(t *testing.T) {
	r := newRig(t)
	err := r.svc.Read(t.Context(), r.taskID, 7, func(logreads.Event) error { return nil })
	assert.ErrorIs(t, err, logreads.ErrAttemptNotFound)
	r.attempt.CustomerLog = ""
	r.attempts.Set(r.attempt)
	_, err = r.read(t)
	assert.ErrorIs(t, err, logreads.ErrNoCustomerLog)
}

// A release check leg's node has no task of its own: a read by its attempt
// id finds the node's log in the customer's bucket and asks the worker for
// it, as a read of a production attempt does.
func TestAReadByAttemptIDReadsALegNodesLogThroughTheWorker(t *testing.T) {
	r := newRig(t)
	node := model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "worker", Status: pkgmodel.AttemptStatusSucceeded,
		WorkerUp: true, CustomerLog: "s3://acme-logs/continuo-logs/val-1/a-2/dbt-job.log", CustomerLogComplete: true}
	r.attempts.PutLegNode(t, "rel-1", "e2e_schema.orders", node)
	r.worker(t, func(read workerconn.LogRead) {
		assert.Equal(t, node.ID, read.Attempt)
		assert.Equal(t, node.CustomerLog, read.Location)
		_, err := r.svc.Answer(context.Background(), acme, read.Request, "", strings.NewReader("1 of 1 OK created sql table model orders\n"))
		assert.NoError(t, err)
	})
	var got []logreads.Event
	err := r.svc.ReadAttempt(t.Context(), node.ID, func(e logreads.Event) error {
		got = append(got, e)
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, got)
	assert.Equal(t, logreads.Header{WorkerID: "worker", Location: node.CustomerLog, Complete: true, WorkerUp: true}, *got[0].Header)
	assert.Equal(t, "1 of 1 OK created sql table model orders\n", data(got))

	err = r.svc.ReadAttempt(t.Context(), uuid.New(), func(logreads.Event) error { return nil })
	assert.ErrorIs(t, err, logreads.ErrAttemptNotFound, "an id the port holds no attempt for")
}

// An answer is taken only from the worker the read was sent to, and only for
// a read this instance sent.
func TestAnAnswerIsTakenOnlyFromTheWorkerAsked(t *testing.T) {
	r := newRig(t)
	refused, err := r.svc.Answer(context.Background(), acme, uuid.NewString(), "", strings.NewReader("forged"))
	require.NoError(t, err)
	assert.NotEmpty(t, refused, "a read no instance sent")

	answered := make(chan string, 1)
	r.worker(t, func(read workerconn.LogRead) {
		other := workerconn.Identity{TenantID: "globex", WorkerID: "worker"}
		refused, _ := r.svc.Answer(context.Background(), other, read.Request, "", strings.NewReader("forged"))
		answered <- refused
		_, _ = r.svc.Answer(context.Background(), acme, read.Request, "", strings.NewReader("the real log"))
	})
	got, err := r.read(t)
	require.NoError(t, err)
	assert.NotEmpty(t, <-answered, "another tenant's worker answers nothing")
	assert.Equal(t, "the real log", data(got))
}

// A worker whose answer breaks midway ends the read with the break.
func TestAnAnswerThatBreaksEndsTheRead(t *testing.T) {
	r := newRig(t)
	r.worker(t, func(read workerconn.LogRead) {
		_, err := r.svc.Answer(context.Background(), acme, read.Request, "", io.MultiReader(strings.NewReader("half"), failing{}))
		assert.Error(t, err)
	})
	_, err := r.read(t)
	assert.ErrorIs(t, err, logreads.ErrWorkerProblem)
}

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// A reader who leaves closes the read: the worker's answer stops at once
// with ErrLogReadClosed, so the worker's Deliver ends and the worker can answer another read.
func TestAReaderWhoLeavesStopsTheWorkersAnswer(t *testing.T) {
	r := newRig(t)
	answered := make(chan error, 1)
	r.worker(t, func(read workerconn.LogRead) {
		_, err := r.svc.Answer(context.Background(), acme, read.Request, "", strings.NewReader(strings.Repeat("x", 20<<20)))
		answered <- err
	})
	ctx, cancel := context.WithCancel(t.Context())
	err := r.svc.Read(ctx, r.taskID, 0, func(e logreads.Event) error {
		if e.Data != nil {
			cancel()
		}
		return nil
	})
	require.Error(t, err)
	select {
	case err := <-answered:
		assert.ErrorIs(t, err, ports.ErrLogReadClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("the worker's answer did not stop once the reader left")
	}
}
