// Package identitytest holds the behaviour every ports.IdentityStore keeps
// (RunContract) and Memory, a store in memory that keeps it.
package identitytest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// RunContract holds each store newStore builds, which holds no identity yet,
// to the behaviour every ports.IdentityStore shares: it loads an empty
// identity until one is saved, and then the identity saved last.
func RunContract(t *testing.T, newStore func(t *testing.T) ports.IdentityStore) {
	ctx := context.Background()
	t.Run("a store that holds no identity loads an empty one", func(t *testing.T) {
		got, err := newStore(t).Load(ctx)
		require.NoError(t, err)
		assert.Equal(t, identity.Identity{}, got)
	})
	t.Run("the identity saved last is the one loaded", func(t *testing.T) {
		s := newStore(t)
		first := identity.Identity{Key: []byte("KEY"), Certificate: []byte("CERT"), StampKey: []byte("STAMP")}
		require.NoError(t, s.Save(ctx, first))
		got, err := s.Load(ctx)
		require.NoError(t, err)
		assert.Equal(t, first, got)
		renewed := first
		renewed.Certificate = []byte("RENEWED")
		require.NoError(t, s.Save(ctx, renewed))
		got, err = s.Load(ctx)
		require.NoError(t, err)
		assert.Equal(t, renewed, got)
	})
}

// Memory is a ports.IdentityStore in memory. It keeps RunContract
// (TestTheFakeKeepsTheContract).
type Memory struct {
	mu sync.Mutex
	id identity.Identity
}

var _ ports.IdentityStore = (*Memory)(nil)

// Load implements ports.IdentityStore.
func (m *Memory) Load(context.Context) (identity.Identity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.id, nil
}

// Save implements ports.IdentityStore.
func (m *Memory) Save(_ context.Context, id identity.Identity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.id = id
	return nil
}

// Registered returns the identity of a worker of tenant that registered: a
// key, and a self-signed certificate that names tenant as its organization,
// as the certificate execution-controller signs names the tenant of the
// registration token.
func Registered(t testing.TB, tenant string) identity.Identity {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "worker", Organization: []string{tenant}},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	return identity.Identity{Key: pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		Certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), StampKey: []byte("stamp")}
}

// NewRegistered returns a Memory that holds the identity of a worker of
// tenant that registered (Registered).
func NewRegistered(t testing.TB, tenant string) *Memory {
	t.Helper()
	return &Memory{id: Registered(t, tenant)}
}
