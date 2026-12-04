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

func TestRegister_SignsACertificateForTheTokensTenant(t *testing.T) {
	s := &signer{}
	r := workerconn.NewRegistrar(tokens{"tok": "acme"}, s, 24*time.Hour)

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
			r := workerconn.NewRegistrar(tokens{"tok": "acme"}, c.signer, time.Hour)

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
	r := workerconn.NewRegistrar(tokens{"tok": "acme"}, &signer{err: errors.New("disk")}, time.Hour)

	_, refusal, err := r.Register(context.Background(), workerconn.Registration{WorkerID: "worker", Token: "tok", CertificateRequest: []byte("csr")})

	require.Error(t, err)
	assert.Nil(t, refusal)
}
