package portstest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// RunLogReadRelayContract holds the relay newRelay builds, whose writers stop
// once a read's reader read nothing for stall, to the behaviour every
// ports.LogReadRelay shares: a read asked for reaches every listener, pieces
// are read in order and once, a reader that lags holds the writer back, and a
// read never opened, closed, or whose reader stopped reading takes no piece.
func RunLogReadRelayContract(t *testing.T, newRelay func(t *testing.T, stall time.Duration) ports.LogReadRelay) {
	t.Helper()
	ctx := context.Background()
	t.Run("a read asked for reaches every listener", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		lctx, cancel := context.WithCancel(ctx)
		defer cancel()
		got := make(chan workerconn.LogRead, 4)
		for range 2 {
			go func() { _ = relay.Requests(lctx, func(r workerconn.LogRead) { got <- r }) }()
		}
		time.Sleep(300 * time.Millisecond) // both listeners read from now on
		read := workerconn.LogRead{Request: uuid.NewString(), Worker: workerconn.Identity{TenantID: "acme", WorkerID: "worker"},
			Attempt: uuid.New(), Location: "s3://acme-logs/continuo-logs/job-1/a-1/dbt-job.log"}
		require.NoError(t, relay.Ask(ctx, read))
		for i := range 2 {
			select {
			case r := <-got:
				assert.Equal(t, read, r)
			case <-time.After(5 * time.Second):
				t.Fatalf("listener %d did not hear the read", i)
			}
		}
	})
	t.Run("pieces are read in order and once", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		t.Cleanup(func() { _ = relay.Close(ctx, request) })
		require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("one\n")}))
		require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("two\n")}))
		require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{End: true}))
		got, err := relay.Read(ctx, request, "", time.Second)
		require.NoError(t, err)
		require.Len(t, got, 3)
		assert.Equal(t, []string{"one\n", "two\n"}, []string{string(got[0].Data), string(got[1].Data)})
		assert.True(t, got[2].End)
		for _, p := range got {
			assert.NotEmpty(t, p.Cursor)
		}
		again, err := relay.Read(ctx, request, got[2].Cursor, 50*time.Millisecond)
		require.NoError(t, err)
		assert.Empty(t, again, "nothing is read twice")
		problem := uuid.NewString()
		require.NoError(t, relay.Open(ctx, problem))
		t.Cleanup(func() { _ = relay.Close(ctx, problem) })
		require.NoError(t, relay.Write(ctx, problem, workerconn.LogPiece{Problem: "the customer's bucket holds no log"}))
		got, err = relay.Read(ctx, problem, "", time.Second)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "the customer's bucket holds no log", got[0].Problem)
	})
	t.Run("a reader that waits gets the piece written meanwhile", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		t.Cleanup(func() { _ = relay.Close(ctx, request) })
		go func() {
			time.Sleep(100 * time.Millisecond)
			_ = relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("late\n")})
		}()
		got, err := relay.Read(ctx, request, "", 5*time.Second)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "late\n", string(got[0].Data))
	})
	t.Run("a reader that lags holds the writer back", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		t.Cleanup(func() { _ = relay.Close(ctx, request) })
		for i := range ports.LogReadWindow {
			require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: fmt.Appendf(nil, "%d\n", i)}))
		}
		short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		assert.ErrorIs(t, relay.Write(short, request, workerconn.LogPiece{Data: []byte("past the window\n")}), context.DeadlineExceeded)
		got, err := relay.Read(ctx, request, "", time.Second)
		require.NoError(t, err)
		require.Len(t, got, ports.LogReadWindow, "the Write that waited added nothing")
		require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("after the read\n")}))
	})
	t.Run("a closed read takes no more pieces", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("one\n")}))
		require.NoError(t, relay.Close(ctx, request))
		assert.ErrorIs(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("two\n")}), ports.ErrLogReadClosed)
	})
	t.Run("a writer held back by a closed read stops", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		for i := range ports.LogReadWindow {
			require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: fmt.Appendf(nil, "%d\n", i)}))
		}
		done := make(chan error, 1)
		go func() { done <- relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("held back\n")}) }()
		time.Sleep(100 * time.Millisecond)
		require.NoError(t, relay.Close(ctx, request))
		select {
		case err := <-done:
			assert.ErrorIs(t, err, ports.ErrLogReadClosed)
		case <-time.After(5 * time.Second):
			t.Fatal("the held back Write did not stop once the read closed")
		}
	})
	t.Run("a read never opened takes no piece", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		assert.ErrorIs(t, relay.Write(ctx, uuid.NewString(), workerconn.LogPiece{Data: []byte("one\n")}), ports.ErrLogReadClosed)
	})
	t.Run("a reader that keeps reading keeps the read open past the stall time", func(t *testing.T) {
		relay := newRelay(t, 300*time.Millisecond)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		t.Cleanup(func() { _ = relay.Close(ctx, request) })
		for i := range 6 {
			require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: fmt.Appendf(nil, "%d\n", i)}))
			time.Sleep(100 * time.Millisecond)
			_, err := relay.Read(ctx, request, "", 0)
			require.NoError(t, err)
		}
	})
	t.Run("a writer whose reader stopped reading stops", func(t *testing.T) {
		relay := newRelay(t, 300*time.Millisecond)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		t.Cleanup(func() { _ = relay.Close(ctx, request) })
		for i := range ports.LogReadWindow {
			require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: fmt.Appendf(nil, "%d\n", i)}))
		}
		done := make(chan error, 1)
		go func() { done <- relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("held back\n")}) }()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, ports.ErrLogReadClosed)
		case <-time.After(5 * time.Second):
			t.Fatal("the held back Write did not stop once its reader stopped reading")
		}
	})
	t.Run("a read that lapsed stays closed after a later Read", func(t *testing.T) {
		relay := newRelay(t, 300*time.Millisecond)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		t.Cleanup(func() { _ = relay.Close(ctx, request) })
		time.Sleep(500 * time.Millisecond)
		_, err := relay.Read(ctx, request, "", 0)
		require.NoError(t, err)
		assert.ErrorIs(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("late\n")}), ports.ErrLogReadClosed)
	})
	t.Run("a closed read holds nothing", func(t *testing.T) {
		relay := newRelay(t, time.Minute)
		request := uuid.NewString()
		require.NoError(t, relay.Open(ctx, request))
		require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("one\n")}))
		require.NoError(t, relay.Close(ctx, request))
		got, err := relay.Read(ctx, request, "", 50*time.Millisecond)
		require.NoError(t, err)
		assert.Empty(t, got)
	})
}
