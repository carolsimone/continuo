package identity_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sign plays the worker certificate authority: it signs the request's key
// for the validity window [notBefore, notAfter].
func sign(t *testing.T, csrPEM []byte, notBefore, notAfter time.Time) []byte {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true,
		BasicConstraintsValid: true, NotBefore: notBefore, NotAfter: notAfter.Add(time.Hour)}
	block, _ := pem.Decode(csrPEM)
	require.NotNil(t, block)
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: csr.Subject, NotBefore: notBefore, NotAfter: notAfter}, ca, csr.PublicKey, caKey)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestARequestCarriesTheWorkersOwnKeyAndID(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)

	csrPEM, err := identity.CertificateRequest(key, "worker")

	require.NoError(t, err)
	block, _ := pem.Decode(csrPEM)
	require.NotNil(t, block)
	assert.Equal(t, "CERTIFICATE REQUEST", block.Type)
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	require.NoError(t, err)
	require.NoError(t, csr.CheckSignature())
	assert.Equal(t, "worker", csr.Subject.CommonName)
}

// A worker registers when it has no key or no certificate, when its
// certificate is not for its key, and once a third or less of its
// certificate's validity is left; otherwise it keeps the identity it has.
func TestRegistrationNeeded(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)
	otherKey, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	start := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	cert := sign(t, csr, start, start.Add(24*time.Hour))

	cases := map[string]struct {
		id   identity.Identity
		now  time.Time
		need bool
	}{
		"fresh":           {identity.Identity{Key: key, Certificate: cert}, start.Add(time.Hour), false},
		"two thirds used": {identity.Identity{Key: key, Certificate: cert}, start.Add(16*time.Hour + time.Second), true},
		"expired":         {identity.Identity{Key: key, Certificate: cert}, start.Add(25 * time.Hour), true},
		"no key":          {identity.Identity{Certificate: cert}, start.Add(time.Hour), true},
		"no certificate":  {identity.Identity{Key: key}, start.Add(time.Hour), true},
		"unreadable":      {identity.Identity{Key: key, Certificate: []byte("junk")}, start.Add(time.Hour), true},
		"not for the key": {identity.Identity{Key: otherKey, Certificate: cert}, start.Add(time.Hour), true},
		"unreadable key":  {identity.Identity{Key: []byte("junk"), Certificate: cert}, start.Add(time.Hour), true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			need, reason := c.id.RegistrationNeeded(c.now, "worker")
			assert.Equal(t, c.need, need)
			if c.need {
				assert.NotEmpty(t, reason)
			}
		})
	}
}

// A worker whose configured id differs from the one its certificate names
// registers again: execution-controller would refuse its Hello otherwise.
func TestRegistrationNeededWhenTheWorkerIDChanged(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	start := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	id := identity.Identity{Key: key, Certificate: sign(t, csr, start, start.Add(24*time.Hour))}

	need, reason := id.RegistrationNeeded(start.Add(time.Hour), "worker-2")

	assert.True(t, need)
	assert.Contains(t, reason, "worker-2")
}
