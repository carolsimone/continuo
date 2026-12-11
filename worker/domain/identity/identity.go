// Package identity is the worker's own identity: the private key it makes and
// never sends anywhere, the certificate execution-controller signed for it,
// which names its tenant and its id, and the key it stamps files with, which
// never leaves it either.
package identity

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/worker/domain/stamp"
)

// Identity is the worker's key and certificate, both PEM-encoded, and its
// stamp key (domain/stamp), which every registration makes anew.
type Identity struct {
	Key         []byte
	Certificate []byte
	StampKey    []byte
}

// Tenant returns the tenant the certificate names (its organization).
func (i Identity) Tenant() (string, error) {
	cert, err := i.certificate()
	if err != nil {
		return "", err
	}
	if len(cert.Subject.Organization) != 1 || cert.Subject.Organization[0] == "" {
		return "", fmt.Errorf("the worker's certificate names no tenant")
	}
	return cert.Subject.Organization[0], nil
}

// Stamper is the stamper of i's stamp key for the tenant i's certificate
// names.
func (i Identity) Stamper() (stamp.Stamper, error) {
	tenant, err := i.Tenant()
	if err != nil {
		return stamp.Stamper{}, fmt.Errorf("its tenant cannot be read from its certificate: %w", err)
	}
	return stamp.NewStamper(i.StampKey, tenant)
}

// NewKey makes a new ECDSA P-256 private key, PEM-encoded as PKCS #8.
func NewKey() ([]byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("make the worker's key: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("encode the worker's key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// CertificateRequest returns a PEM-encoded certificate request for keyPEM,
// signed by it, that names workerID.
func CertificateRequest(keyPEM []byte, workerID string) ([]byte, error) {
	key, err := parseKey(keyPEM)
	if err != nil {
		return nil, err
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: workerID}}, key)
	if err != nil {
		return nil, fmt.Errorf("make the certificate request: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}), nil
}

func parseKey(keyPEM []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(keyPEM)
	if block == nil || block.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("the worker's key is no PEM-encoded PRIVATE KEY")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("read the worker's key: %w", err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("the worker's key is no ECDSA key")
	}
	return key, nil
}

// RegistrationNeeded reports whether the worker named workerID must register
// before it connects, and why: it has no usable key or certificate, the
// certificate is not for the key or names another worker, or the certificate
// has expired at now. A certificate near its expiry is renewed on the
// connection instead (RenewalDue).
func (i Identity) RegistrationNeeded(now time.Time, workerID string) (bool, string) {
	if len(i.Key) == 0 {
		return true, "the worker has no key"
	}
	key, err := parseKey(i.Key)
	if err != nil {
		return true, err.Error()
	}
	if len(i.Certificate) == 0 {
		return true, "the worker has no certificate"
	}
	cert, err := i.certificate()
	if err != nil {
		return true, err.Error()
	}
	mine, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return true, err.Error()
	}
	theirs, err := x509.MarshalPKIXPublicKey(cert.PublicKey)
	if err != nil || !bytes.Equal(mine, theirs) {
		return true, "the worker's certificate is not for its key"
	}
	if cert.Subject.CommonName != workerID {
		return true, fmt.Sprintf("the worker's certificate names worker %q, and the worker is %q", cert.Subject.CommonName, workerID)
	}
	if !now.Before(cert.NotAfter) {
		return true, fmt.Sprintf("the worker's certificate expired at %s", cert.NotAfter.UTC().Format(time.RFC3339))
	}
	return false, ""
}

// RenewalDue reports whether the certificate should be renewed on the
// connection at now: a third or less of its validity is left, and it has not
// expired. An identity whose certificate cannot be read has nothing to renew.
func (i Identity) RenewalDue(now time.Time) bool {
	cert, err := i.certificate()
	if err != nil {
		return false
	}
	renewAt := cert.NotAfter.Add(-cert.NotAfter.Sub(cert.NotBefore) / 3)
	return !now.Before(renewAt) && now.Before(cert.NotAfter)
}

// certificate parses the PEM-encoded certificate.
func (i Identity) certificate() (*x509.Certificate, error) {
	block, _ := pem.Decode(i.Certificate)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("the worker's certificate is no PEM-encoded CERTIFICATE")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("the worker's certificate cannot be read: %w", err)
	}
	return cert, nil
}

// TLSCertificate returns the key and certificate as the pair the worker
// shows on its connection.
func (i Identity) TLSCertificate() (tls.Certificate, error) {
	return tls.X509KeyPair(i.Certificate, i.Key)
}
