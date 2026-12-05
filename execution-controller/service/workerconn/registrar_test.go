package workerconn_test

import (
	"context"
	"errors"
	"testing"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tokens map[string]string

func (t tokens) TenantOf(token string) (string, bool) { tenant, ok := t[token]; return tenant, ok }

type signer struct {
	signed []domain.Identity
	err    error
}

func (s *signer) Sign(csr []byte, id domain.Identity, lifetime time.Duration) ([]byte, time.Time, error) {
	if s.err != nil {
		return nil, time.Time{}, s.err
	}
	s.signed = append(s.signed, id)
	return []byte("CERT for " + string(csr)), time.Unix(1000, 0).Add(lifetime), nil
}

// removals is a deny list in memory.
type removals map[domain.Identity]bool

func (r removals) Removed(_ context.Context, id domain.Identity) (bool, error) { return r[id], nil }

func TestRegister_SignsACertificateForTheTokensTenant(t *testing.T) {
	s := &signer{}
	r := workerconn.NewRegistrar(tokens{"tok": "acme"}, s, removals{}, 24*time.Hour)

	got, refusal, err := r.Register(context.Background(), workerconn.Registration{WorkerID: "worker", Token: "tok", CertificateRequest: []byte("csr")})

	require.NoError(t, err)
	assert.Nil(t, refusal)
	assert.Equal(t, "acme", got.TenantID)
	assert.Equal(t, []byte("CERT for csr"), got.Certificate)
	assert.Equal(t, time.Unix(1000, 0).Add(24*time.Hour), got.NotAfter)
	assert.Equal(t, []domain.Identity{{TenantID: "acme", WorkerID: "worker"}}, s.signed)
}

func TestRegister_RefusesWithAWordAndSignsNothing(t *testing.T) {
	cases := map[string]struct {
		reg    workerconn.Registration
		signer *signer
		want   model.WorkerConnectionRefusal
	}{
		"unknown token": {workerconn.Registration{WorkerID: "worker", Token: "nope", CertificateRequest: []byte("csr")}, &signer{}, model.WorkerConnectionRefusalTokenRefused},
		"empty token":   {workerconn.Registration{WorkerID: "worker", CertificateRequest: []byte("csr")}, &signer{}, model.WorkerConnectionRefusalTokenRefused},
		"bad worker id": {workerconn.Registration{WorkerID: "Worker!", Token: "tok", CertificateRequest: []byte("csr")}, &signer{}, model.WorkerConnectionRefusalWorkerIDInvalid},
		"bad csr":       {workerconn.Registration{WorkerID: "worker", Token: "tok", CertificateRequest: []byte("csr")}, &signer{err: ports.ErrCertificateRequestInvalid}, model.WorkerConnectionRefusalCertificateRequestInvalid},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := workerconn.NewRegistrar(tokens{"tok": "acme"}, c.signer, removals{}, time.Hour)

			_, refusal, err := r.Register(context.Background(), c.reg)

			require.NoError(t, err)
			require.NotNil(t, refusal)
			assert.Equal(t, c.want, refusal.Reason)
			assert.NotEmpty(t, refusal.Message)
			assert.Empty(t, c.signer.signed)
		})
	}
}

// A signer that fails for another reason than the request is
// execution-controller's own failure, not a refusal.
func TestRegister_ASignerFailureIsAnError(t *testing.T) {
	r := workerconn.NewRegistrar(tokens{"tok": "acme"}, &signer{err: errors.New("disk")}, removals{}, time.Hour)

	_, refusal, err := r.Register(context.Background(), workerconn.Registration{WorkerID: "worker", Token: "tok", CertificateRequest: []byte("csr")})

	require.Error(t, err)
	assert.Nil(t, refusal)
}

// A removed worker gets no certificate: neither by registering again with
// the token, nor by renewing on its connection.
func TestARemovedWorkerGetsNoCertificate(t *testing.T) {
	s := &signer{}
	acmeWorker := domain.Identity{TenantID: "acme", WorkerID: "worker"}
	r := workerconn.NewRegistrar(tokens{"tok": "acme"}, s, removals{acmeWorker: true}, time.Hour)

	_, refusal, err := r.Register(context.Background(), workerconn.Registration{WorkerID: "worker", Token: "tok", CertificateRequest: []byte("csr")})
	require.NoError(t, err)
	require.NotNil(t, refusal)
	assert.Equal(t, model.WorkerConnectionRefusalWorkerRemoved, refusal.Reason)

	_, refusal, err = r.Renew(context.Background(), acmeWorker, []byte("csr"))
	require.NoError(t, err)
	require.NotNil(t, refusal)
	assert.Equal(t, model.WorkerConnectionRefusalWorkerRemoved, refusal.Reason)
	assert.Empty(t, s.signed)
}

// Renewal signs a new certificate for the tenant and the worker of the
// connection, whatever the request names, and refuses a request it cannot
// sign.
func TestRenew_SignsForTheConnectionsWorker(t *testing.T) {
	s := &signer{}
	r := workerconn.NewRegistrar(tokens{}, s, removals{}, 24*time.Hour)
	globexWorker := domain.Identity{TenantID: "globex", WorkerID: "worker"}

	got, refusal, err := r.Renew(context.Background(), globexWorker, []byte("csr"))

	require.NoError(t, err)
	assert.Nil(t, refusal)
	assert.Equal(t, "globex", got.TenantID)
	assert.Equal(t, []byte("CERT for csr"), got.Certificate)
	assert.Equal(t, []domain.Identity{globexWorker}, s.signed)

	r = workerconn.NewRegistrar(tokens{}, &signer{err: ports.ErrCertificateRequestInvalid}, removals{}, time.Hour)
	_, refusal, err = r.Renew(context.Background(), globexWorker, []byte("junk"))
	require.NoError(t, err)
	require.NotNil(t, refusal)
	assert.Equal(t, model.WorkerConnectionRefusalCertificateRequestInvalid, refusal.Reason)
}
