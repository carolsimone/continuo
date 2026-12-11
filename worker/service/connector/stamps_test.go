package connector_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stamperOf is the stamper of the stamp key the identity holds, for tenant.
func stamperOf(t *testing.T, id identity.Identity, tenant string) stamp.Stamper {
	t.Helper()
	s, err := stamp.NewStamper(id.StampKey, tenant)
	require.NoError(t, err)
	return s
}

// Every registration makes a new stamp key, keeps it in the identity beside
// the certificate and hands it to the keyring the files service stamps and
// checks with: a worker that registered again no longer matches the stamps it
// made before, so its first task runs without a parse cache and the next
// compile stamps new ones.
func TestEveryRegistrationMakesANewStampKey(t *testing.T) {
	ring := &stamp.Keyring{}
	store := &memoryStore{}
	h := newHarnessLogging(t, store, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithStamps(ring))
	var mu sync.Mutex
	var keys [][]byte
	h.carrier.onOpen = func() {
		id, _ := store.Load(context.Background())
		mu.Lock()
		keys = append(keys, id.StampKey)
		mu.Unlock()
	}
	h.carrier.openErrs = []error{fmt.Errorf("handshake: %w", ports.ErrCertificateRefused)}
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	require.Equal(t, 2, h.carrier.registerCount())
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, keys, 2)
	assert.Len(t, keys[0], stamp.KeyBytes)
	assert.Len(t, keys[1], stamp.KeyBytes)
	assert.False(t, bytes.Equal(keys[0], keys[1]), "the second registration made a new key")
	stored, _ := store.Load(context.Background())
	got, ok := ring.Stamper()
	require.True(t, ok)
	assert.True(t, got.Equal(stamperOf(t, stored, "default")), "the keyring stamps with the key kept, for the tenant the registration named")
}

// A worker whose identity holds no stamp key yet (one that registered before
// stamps existed) makes one at its next connection, for the tenant its
// certificate names, and keeps it; one that holds a key keeps using it.
func TestAWorkerWithoutAStampKeyMakesOne(t *testing.T) {
	now := time.Now()
	ring := &stamp.Keyring{}
	store := &memoryStore{id: selfSigned(t, "worker", now.Add(-time.Hour), now.Add(23*time.Hour))}
	h := newHarnessLogging(t, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithStamps(ring))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	assert.Zero(t, h.carrier.registerCount())
	stored, _ := store.Load(context.Background())
	require.Len(t, stored.StampKey, stamp.KeyBytes)
	got, ok := ring.Stamper()
	require.True(t, ok)
	assert.True(t, got.Equal(stamperOf(t, stored, "acme")), "the certificate names the tenant")
}

func TestARestartedWorkerKeepsItsStampKey(t *testing.T) {
	now := time.Now()
	id := selfSigned(t, "worker", now.Add(-time.Hour), now.Add(23*time.Hour))
	key, err := stamp.NewKey()
	require.NoError(t, err)
	id.StampKey = key
	ring := &stamp.Keyring{}
	store := &memoryStore{id: id}
	h := newHarnessLogging(t, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithStamps(ring))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	stored, _ := store.Load(context.Background())
	assert.Equal(t, key, stored.StampKey)
	got, ok := ring.Stamper()
	require.True(t, ok)
	assert.True(t, got.Equal(stamperOf(t, id, "acme")))
}
