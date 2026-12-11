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
// checks with, for the tenant the certificate names, as after a restart: a
// worker that registered again no longer matches the stamps it made before,
// so its first task runs without a parse cache and the next compile stamps
// new ones.
func TestEveryRegistrationMakesANewStampKey(t *testing.T) {
	ring := &stamp.Keyring{}
	store := &memoryStore{}
	h := newHarnessLogging(t, store, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithStamps(ring))
	now := time.Now()
	issued := [][]byte{selfSigned(t, "worker", now, now.Add(24*time.Hour)).Certificate, selfSigned(t, "worker", now, now.Add(24*time.Hour)).Certificate}
	h.carrier.certificates = issued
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

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, keys, 2)
	assert.Len(t, keys[0], stamp.KeyBytes)
	assert.Len(t, keys[1], stamp.KeyBytes)
	assert.False(t, bytes.Equal(keys[0], keys[1]), "the second registration made a new key")
	stored, _ := store.Load(context.Background())
	assert.Equal(t, issued[1], stored.Certificate, "the worker registered twice")
	got, ok := ring.Stamper()
	require.True(t, ok)
	assert.True(t, got.Equal(stamperOf(t, stored, "acme")),
		"the keyring stamps with the key kept, for the tenant the certificate names, not the one the answer names")
}

// A worker whose identity holds a certificate it may connect with but no
// stamp key makes one at its next connection, without registering, for the
// tenant its certificate names, and keeps it.
func TestAWorkerWithoutAStampKeyMakesOne(t *testing.T) {
	now := time.Now()
	ring := &stamp.Keyring{}
	id := selfSigned(t, "worker", now.Add(-time.Hour), now.Add(23*time.Hour))
	store := &memoryStore{id: id}
	h := newHarnessLogging(t, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithStamps(ring))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	stored, _ := store.Load(context.Background())
	assert.Equal(t, id.Certificate, stored.Certificate, "no registration: the certificate is the one it had")
	require.Len(t, stored.StampKey, stamp.KeyBytes)
	got, ok := ring.Stamper()
	require.True(t, ok)
	assert.True(t, got.Equal(stamperOf(t, stored, "acme")), "the certificate names the tenant")
}

// A worker that holds a stamp key keeps using it after a restart.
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

// A worker that registers again and gets a certificate that names no tenant
// stamps and checks nothing: it keeps no stamper of the key it replaced, which
// its identity no longer holds.
func TestARegistrationWhoseCertificateNamesNoTenantLeavesNoStamper(t *testing.T) {
	ring := &stamp.Keyring{}
	store := &memoryStore{}
	h := newHarnessLogging(t, store, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithStamps(ring))
	now := time.Now()
	h.carrier.certificates = [][]byte{
		selfSigned(t, "worker", now, now.Add(24*time.Hour)).Certificate,
		selfSignedFor(t, "worker", nil, now, now.Add(24*time.Hour)).Certificate,
	}
	h.carrier.openErrs = []error{fmt.Errorf("handshake: %w", ports.ErrCertificateRefused)}
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	_, ok := ring.Stamper()
	assert.False(t, ok, "the stamper of the first registration's key is gone")
}
