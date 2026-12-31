//go:build integration && linux

package outbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/db/dbtest"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// When the network under the listener's connection dies without a word, the
// waker notices by itself, connects again and signals once for the
// notifications it may have missed, within the time between two heartbeats of a
// worker. It then wakes on rows committed afterwards.
func TestPostgresWaker_ReconnectsWhenItsConnectionDiesSilently(t *testing.T) {
	db := dbForTest(t)
	proxy, cfg := dbtest.NewProxy(t, testPostgresConfig())
	w, err := outbox.NewPostgresWaker(context.Background(), cfg.DSN, testOutboxTable, newTestLogger())
	require.NoError(t, err)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = w.CloseContext(ctx)
	}()
	proxy.CutConnections()
	createRows(t, db, uuid.New(), 1)
	select {
	case <-w.Wake():
		t.Fatal("the row's notification came through a dead connection")
	case <-time.After(time.Second):
	}

	select {
	case <-w.Wake():
	case <-time.After(workerprotocol.HeartbeatInterval):
		t.Fatal("no wake after the listener's connection died")
	}
	select {
	case <-w.Wake():
		t.Fatal("a second wake for one reconnect")
	case <-time.After(500 * time.Millisecond):
	}

	createRows(t, db, uuid.New(), 1)
	select {
	case <-w.Wake():
	case <-time.After(5 * time.Second):
		t.Fatal("no wake for a row committed after the reconnect")
	}
}
