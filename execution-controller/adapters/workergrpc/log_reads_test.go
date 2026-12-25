//go:build integration

package workergrpc_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// A person who opens a succeeded attempt's log reaches the instance that
// holds the worker's connection: the instance sends the worker a ReadLog on
// its control stream, and the worker's Deliver of kind read_log reaches the
// reader whole. An answer the instance did not ask that worker for is
// refused.
func TestAReadLogReachesTheWorkerAndItsAnswerTheReader(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	quiet := slog.New(slog.DiscardHandler)
	relay, attempts := fakes.NewFakeLogReadRelay(time.Minute), fakes.NewFakeAttemptWatchReader()
	conns := &lateSessions{}
	reads := logreads.New(logreads.Config{AnswerWait: 5 * time.Second}, relay, attempts, conns, quiet)
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0", nil, []workergrpc.Option{workergrpc.WithLogReads(reads)})
	conns.sessions = h.sessions
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = relay.Requests(ctx, reads.Take) }()

	cert := h.register(t, "worker")
	client := h.dial(t, cert)
	stream, err := client.Attempts(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(hello("worker", 1)))
	welcome, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, welcome.GetWelcome().GetAccepted(), "welcome: %v", welcome)

	taskID, location := uuid.New(), "s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log"
	attempt := model.WatchedAttempt{ID: uuid.New(), TenantID: "default", WorkerID: "worker", Status: pkgmodel.AttemptStatusSucceeded,
		WorkerUp: true, CustomerLog: location, CustomerLogComplete: true}
	attempts.Put(t, taskID, 0, attempt)
	whole := strings.Repeat("a line of the log\n", 100000)
	answered, delivered := make(chan string, 1), make(chan struct{})
	go func() {
		defer close(delivered)
		for {
			m, err := stream.Recv()
			if err != nil {
				return
			}
			r := m.GetReadLog()
			if r == nil {
				continue
			}
			assert.Equal(t, location, r.GetLocation())
			assert.Equal(t, attempt.ID.String(), r.GetAttempt())
			forged, err := client.Deliver(ctx)
			require.NoError(t, err)
			require.NoError(t, forged.Send(&workerv1.FileChunk{Attempt: r.GetAttempt(), Kind: workerprotocol.FileKindReadLog, File: uuid.NewString(),
				Data: []byte("forged")}))
			stored, err := forged.CloseAndRecv()
			require.NoError(t, err)
			answered <- stored.GetRefused()
			up, err := client.Deliver(ctx)
			require.NoError(t, err)
			for i, b := 0, []byte(whole); i < len(b); i += workerprotocol.FileChunkBytes {
				chunk := &workerv1.FileChunk{Data: b[i:min(i+workerprotocol.FileChunkBytes, len(b))]}
				if i == 0 {
					chunk.Attempt, chunk.Kind, chunk.File = r.GetAttempt(), workerprotocol.FileKindReadLog, r.GetRequest()
				}
				require.NoError(t, up.Send(chunk))
			}
			_, err = up.CloseAndRecv()
			require.NoError(t, err)
			return
		}
	}()

	var got strings.Builder
	err = reads.Read(ctx, taskID, 0, func(e logreads.Event) error {
		got.Write(e.Data)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, len(whole), got.Len())
	assert.Equal(t, whole, got.String())
	assert.Contains(t, <-answered, "is no read execution-controller asked worker worker for")
	// The reader has the whole log before the worker is told that it was taken. The
	// end of the test closes the worker's connection, so it waits for that answer.
	<-delivered
}

// lateSessions hands a read to the server's sessions, which the server the
// reads service is given to builds.
type lateSessions struct{ sessions *workerconn.Sessions }

func (l *lateSessions) ReadLog(r domain.LogRead) bool { return l.sessions.ReadLog(r) }
