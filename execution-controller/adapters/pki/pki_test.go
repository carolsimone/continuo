package pki_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/pki"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testCA returns a self-signed certificate authority, PEM-encoded.
func testCA(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test worker CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func csrPEM(t *testing.T, key any) []byte {
	t.Helper()
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "ignored", Organization: []string{"evil"}}}, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
}

func TestSign_IssuesAClientCertificateThatNamesTheWorkerAndVerifies(t *testing.T) {
	caCert, caKey := testCA(t)
	authority, err := pki.LoadAuthority(caCert, caKey)
	require.NoError(t, err)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	id := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}

	certPEM, notAfter, err := authority.Sign(csrPEM(t, key), id, 24*time.Hour)

	require.NoError(t, err)
	block, _ := pem.Decode(certPEM)
	require.NotNil(t, block)
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	assert.Equal(t, notAfter, cert.NotAfter)
	assert.WithinDuration(t, time.Now().Add(24*time.Hour), cert.NotAfter, time.Minute)
	assert.Equal(t, &key.PublicKey, cert.PublicKey.(*ecdsa.PublicKey), "the certificate carries the worker's own key")
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caCert))
	_, err = cert.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)

	got, err := pki.IdentityOf(cert)
	require.NoError(t, err)
	assert.Equal(t, id, got, "the request's own subject is ignored")
}

func TestSign_RefusesARequestItWillNotSign(t *testing.T) {
	caCert, caKey := testCA(t)
	authority, err := pki.LoadAuthority(caCert, caKey)
	require.NoError(t, err)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	good := csrPEM(t, mustECKey(t))
	tampered := []byte(string(good))
	block, _ := pem.Decode(tampered)
	block.Bytes[len(block.Bytes)-3] ^= 0xff
	tampered = pem.EncodeToMemory(block)

	for name, csr := range map[string][]byte{
		"not PEM":       []byte("hello"),
		"wrong type":    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte{1, 2}}),
		"bad signature": tampered,
		"RSA key":       csrPEM(t, rsaKey),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := authority.Sign(csr, workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, time.Hour)
			assert.ErrorIs(t, err, ports.ErrCertificateRequestInvalid)
		})
	}
}

func mustECKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	return key
}

func TestLoadAuthority_RefusesAKeyThatIsNotTheCertificates(t *testing.T) {
	caCert, _ := testCA(t)
	_, otherKey := testCA(t)
	_, err := pki.LoadAuthority(caCert, otherKey)
	assert.Error(t, err)
}

func TestIdentityOf_RefusesACertificateWithoutAWorkerName(t *testing.T) {
	for name, subject := range map[string]pkix.Name{
		"no tenant":     {CommonName: "worker"},
		"bad worker id": {CommonName: "Worker!", Organization: []string{"acme"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := pki.IdentityOf(&x509.Certificate{Subject: subject})
			assert.Error(t, err)
		})
	}
}

func TestStandingToken_AcceptsOnlyItsTokenForItsTenant(t *testing.T) {
	tok := pki.NewStandingToken("s3cret-token", "default")

	tenant, ok := tok.TenantOf("s3cret-token")
	assert.True(t, ok)
	assert.Equal(t, "default", tenant)
	for _, wrong := range []string{"", "s3cret-toke", "s3cret-token ", "S3CRET-TOKEN"} {
		_, ok := tok.TenantOf(wrong)
		assert.False(t, ok, wrong)
	}
}

func TestLoadWorkerPort_ReadsTheFolderAndNamesAMissingFile(t *testing.T) {
	dir := t.TempDir()
	caCert, caKey := testCA(t)
	authority, err := pki.LoadAuthority(caCert, caKey)
	require.NoError(t, err)
	// execution-controller's own certificate, signed by the authority.
	serverKey := mustECKey(t)
	serverCert, _, err := authority.Sign(csrPEM(t, serverKey), workerconn.Identity{TenantID: "x", WorkerID: "execution-controller"}, time.Hour)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	require.NoError(t, err)
	write := func(name string, b []byte) { require.NoError(t, os.WriteFile(filepath.Join(dir, name), b, 0o600)) }
	write("ca.crt", caCert)
	write("ca.key", caKey)
	write("tls.crt", serverCert)
	write("tls.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))

	_, err = pki.LoadWorkerPort(dir, "default")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "token")

	write("token", []byte("  \n"))
	_, err = pki.LoadWorkerPort(dir, "default")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")

	write("token", []byte("tok\n"))
	port, err := pki.LoadWorkerPort(dir, "default")
	require.NoError(t, err)
	tenant, ok := port.Token.TenantOf("tok")
	assert.True(t, ok)
	assert.Equal(t, "default", tenant)
	assert.Equal(t, tls.VerifyClientCertIfGiven, port.TLS.ClientAuth)
}
