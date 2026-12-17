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
	"strings"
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

func TestStandingTokens_AcceptEachTenantsTokenForThatTenantOnly(t *testing.T) {
	tokens, err := pki.NewStandingTokens(map[string]string{"default": "s3cret-token", "globex": "globex-token"})
	require.NoError(t, err)

	for token, want := range map[string]string{"s3cret-token": "default", "globex-token": "globex"} {
		tenant, ok := tokens.TenantOf(token)
		assert.True(t, ok, token)
		assert.Equal(t, want, tenant, token)
	}
	for _, wrong := range []string{"", "s3cret-toke", "s3cret-token ", "S3CRET-TOKEN", "globex", "default"} {
		_, ok := tokens.TenantOf(wrong)
		assert.False(t, ok, wrong)
	}
}

func TestNewStandingTokens_RefusesATokenThatNamesNoOneTenant(t *testing.T) {
	for name, byTenant := range map[string]map[string]string{
		"no token":                       {},
		"an empty token":                 {"default": "tok", "globex": ""},
		"one token for two tenants":      {"default": "tok", "globex": "tok"},
		"an empty tenant":                {"": "tok"},
		"a capital letter":               {"Globex": "tok"},
		"a slash":                        {"globex/eu": "tok"},
		"a dot":                          {"globex.eu": "tok"},
		"a leading hyphen":               {"-globex": "tok"},
		"a trailing hyphen":              {"globex-": "tok"},
		"longer than a DNS label allows": {strings.Repeat("a", 64): "tok"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := pki.NewStandingTokens(byTenant)
			assert.Error(t, err)
		})
	}
	_, err := pki.NewStandingTokens(map[string]string{strings.Repeat("a", 63): "tok", "globex-eu-2": "tok2"})
	assert.NoError(t, err, "a lowercase DNS label of up to 63 characters names a tenant")
}

// workerPKIDir writes a worker PKI folder with every file but the tokens:
// the authority, and execution-controller's certificate it signed.
func workerPKIDir(t *testing.T) string {
	t.Helper()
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
	writeFile(t, dir, "ca.crt", caCert)
	writeFile(t, dir, "ca.key", caKey)
	writeFile(t, dir, "tls.crt", serverCert)
	writeFile(t, dir, "tls.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	return dir
}

func writeFile(t *testing.T, dir, name string, b []byte) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), b, 0o600))
}

func TestLoadWorkerPort_ReadsTheFolderAndNamesAMissingFile(t *testing.T) {
	dir := workerPKIDir(t)

	_, err := pki.LoadWorkerPort(dir, "default")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "token")

	writeFile(t, dir, "token", []byte("  \n"))
	_, err = pki.LoadWorkerPort(dir, "default")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")

	writeFile(t, dir, "token", []byte("tok\n"))
	port, err := pki.LoadWorkerPort(dir, "default")
	require.NoError(t, err)
	tenant, ok := port.Tokens.TenantOf("tok")
	assert.True(t, ok)
	assert.Equal(t, "default", tenant)
	assert.Equal(t, tls.VerifyClientCertIfGiven, port.TLS.ClientAuth)
}

// A Secret mounted as a folder holds one file per key beside the folders
// Kubernetes keeps its versions in (..data and a timestamped one): each file
// token.<tenant> is that tenant's standing token, and the rest are not
// tokens.
func TestLoadWorkerPort_ReadsEachTenantsTokenFile(t *testing.T) {
	dir := workerPKIDir(t)
	writeFile(t, dir, "token", []byte("default-token\n"))
	writeFile(t, dir, "token.globex", []byte("globex-token\n"))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "..data"), 0o700))
	writeFile(t, filepath.Join(dir, "..data"), "token.initech", []byte("never-read"))

	port, err := pki.LoadWorkerPort(dir, "default")
	require.NoError(t, err)

	for token, want := range map[string]string{"default-token": "default", "globex-token": "globex"} {
		tenant, ok := port.Tokens.TenantOf(token)
		assert.True(t, ok, token)
		assert.Equal(t, want, tenant)
	}
	_, ok := port.Tokens.TenantOf("never-read")
	assert.False(t, ok, "a file under a folder of the mount is no token")
}

func TestLoadWorkerPort_RefusesATenantsTokenFileItCannotUse(t *testing.T) {
	for name, c := range map[string]struct {
		file, token, mentions string
	}{
		"an empty token":                 {file: "token.globex", token: " \n", mentions: "token.globex"},
		"a tenant name it cannot carry":  {file: "token.Globex", token: "globex-token", mentions: "token.Globex"},
		"the token of another tenant":    {file: "token.globex", token: "default-token", mentions: "token.globex"},
		"the default tenant named again": {file: "token.default", token: "other-token", mentions: "token.default"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := workerPKIDir(t)
			writeFile(t, dir, "token", []byte("default-token"))
			writeFile(t, dir, c.file, []byte(c.token))

			_, err := pki.LoadWorkerPort(dir, "default")
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.mentions)
		})
	}
}
