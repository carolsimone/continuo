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
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sign plays the worker certificate authority: it signs the request's key
// for the validity window [notBefore, notAfter].
func sign(t *testing.T, csrPEM []byte, notBefore, notAfter time.Time) []byte {
	t.Helper()
	return signFor(t, csrPEM, "", notBefore, notAfter)
}

// signFor is sign of a certificate that names tenant as its organization,
// as execution-controller names the tenant of the registration token; an
// empty tenant names none.
func signFor(t *testing.T, csrPEM []byte, tenant string, notBefore, notAfter time.Time) []byte {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true,
		BasicConstraintsValid: true, NotBefore: notBefore, NotAfter: notAfter.Add(time.Hour)}
	block, _ := pem.Decode(csrPEM)
	require.NotNil(t, block)
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	require.NoError(t, err)
	subject := csr.Subject
	if tenant != "" {
		subject.Organization = []string{tenant}
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: subject, NotBefore: notBefore, NotAfter: notAfter}, ca, csr.PublicKey, caKey)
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
// certificate is not for its key, and once its certificate has expired;
// otherwise it keeps the identity it has, and renews a certificate near its
// expiry on the connection instead.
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
		"two thirds used": {identity.Identity{Key: key, Certificate: cert}, start.Add(16*time.Hour + time.Second), false},
		"expired":         {identity.Identity{Key: key, Certificate: cert}, start.Add(24 * time.Hour), true},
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

// A certificate is renewed on the connection once a third or less of its
// validity is left, and not before; an expired one is registered again
// instead, and an identity with no readable certificate has nothing to renew.
func TestRenewalDue(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	start := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	id := identity.Identity{Key: key, Certificate: sign(t, csr, start, start.Add(24*time.Hour))}

	assert.False(t, id.RenewalDue(start.Add(16*time.Hour-time.Second)))
	assert.True(t, id.RenewalDue(start.Add(16*time.Hour)))
	assert.True(t, id.RenewalDue(start.Add(24*time.Hour-time.Second)))
	assert.False(t, id.RenewalDue(start.Add(24*time.Hour)), "an expired certificate is registered again, not renewed")
	assert.False(t, identity.Identity{Key: key, Certificate: []byte("junk")}.RenewalDue(start))
}

// The tenant a worker stamps its files for is the one its certificate names.
func TestTheTenantIsTheOneTheCertificateNames(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	now := time.Now()

	tenant, err := identity.Identity{Key: key, Certificate: signFor(t, csr, "acme", now, now.Add(time.Hour))}.Tenant()
	require.NoError(t, err)
	assert.Equal(t, "acme", tenant)

	_, err = identity.Identity{Key: key, Certificate: sign(t, csr, now, now.Add(time.Hour))}.Tenant()
	require.Error(t, err, "a certificate that names no tenant")
	_, err = identity.Identity{Key: key}.Tenant()
	require.Error(t, err, "no certificate")
}

// An identity stamps with its stamp key for the tenant its certificate names,
// and cannot stamp while its certificate names none.
func TestAnIdentityStampsForTheTenantItsCertificateNames(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	stampKey, err := stamp.NewKey()
	require.NoError(t, err)
	now := time.Now()

	got, err := identity.Identity{Key: key, StampKey: stampKey, Certificate: signFor(t, csr, "acme", now, now.Add(time.Hour))}.Stamper()
	require.NoError(t, err)
	want, err := stamp.NewStamper(stampKey, "acme")
	require.NoError(t, err)
	assert.True(t, got.Equal(want))

	_, err = identity.Identity{Key: key, StampKey: stampKey, Certificate: sign(t, csr, now, now.Add(time.Hour))}.Stamper()
	require.Error(t, err, "a certificate that names no tenant")
	_, err = identity.Identity{Key: key, Certificate: signFor(t, csr, "acme", now, now.Add(time.Hour))}.Stamper()
	require.Error(t, err, "no stamp key")
}
