// Package pki holds execution-controller's worker certificate authority: it
// signs each worker's certificate, reads the worker a certificate names,
// checks the standing registration token and builds the TLS settings of the
// worker port.
package pki

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"sort"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// clockSkew is how far before the moment of signing a worker certificate
// starts to be valid, so a worker whose clock runs a little behind accepts it.
const clockSkew = 5 * time.Minute

// Authority is the worker certificate authority: its certificate and key.
type Authority struct {
	cert *x509.Certificate
	key  crypto.Signer
	now  func() time.Time
}

var _ ports.CertificateSigner = (*Authority)(nil)

// LoadAuthority reads the PEM-encoded certificate and private key of the
// worker certificate authority. The key must be the certificate's, and the
// certificate a certificate authority's.
func LoadAuthority(certPEM, keyPEM []byte) (*Authority, error) {
	cert, err := parseCertificate(certPEM)
	if err != nil {
		return nil, fmt.Errorf("worker certificate authority: %w", err)
	}
	if !cert.IsCA {
		return nil, errors.New("worker certificate authority: the certificate is not a certificate authority's")
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("worker certificate authority: %w", err)
	}
	signer, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New("worker certificate authority: the key cannot sign")
	}
	return &Authority{cert: cert, key: signer, now: time.Now}, nil
}

// Sign signs csr as a client certificate whose subject names id (the worker
// id as its common name, the tenant as its organization) and whose key is
// the request's own; the request's subject is ignored. It takes an ECDSA
// P-256 or an Ed25519 key.
func (a *Authority) Sign(csrPEM []byte, id workerconn.Identity, lifetime time.Duration) ([]byte, time.Time, error) {
	csr, err := parseRequest(csrPEM)
	if err != nil {
		return nil, time.Time{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("serial number: %w", err)
	}
	now := a.now().UTC().Truncate(time.Second)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: id.WorkerID, Organization: []string{id.TenantID}},
		NotBefore:    now.Add(-clockSkew),
		NotAfter:     now.Add(lifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, csr.PublicKey, a.key)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("sign the worker certificate: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), tmpl.NotAfter, nil
}

func parseRequest(csrPEM []byte) (*x509.CertificateRequest, error) {
	block, _ := pem.Decode(csrPEM)
	if block == nil || block.Type != "CERTIFICATE REQUEST" {
		return nil, fmt.Errorf("%w: not a PEM-encoded CERTIFICATE REQUEST", ports.ErrCertificateRequestInvalid)
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ports.ErrCertificateRequestInvalid, err)
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, fmt.Errorf("%w: its signature does not verify: %v", ports.ErrCertificateRequestInvalid, err)
	}
	switch k := csr.PublicKey.(type) {
	case *ecdsa.PublicKey:
		if k.Curve != elliptic.P256() {
			return nil, fmt.Errorf("%w: an ECDSA key must be on curve P-256", ports.ErrCertificateRequestInvalid)
		}
	case ed25519.PublicKey:
	default:
		return nil, fmt.Errorf("%w: the key must be ECDSA P-256 or Ed25519", ports.ErrCertificateRequestInvalid)
	}
	return csr, nil
}

// IdentityOf returns the worker a worker certificate names: the tenant its
// organization names and the worker id its common name names.
func IdentityOf(cert *x509.Certificate) (workerconn.Identity, error) {
	if len(cert.Subject.Organization) != 1 || cert.Subject.Organization[0] == "" {
		return workerconn.Identity{}, errors.New("the certificate names no tenant")
	}
	if !workerconn.ValidWorkerID(cert.Subject.CommonName) {
		return workerconn.Identity{}, fmt.Errorf("the certificate names no valid worker id (%q)", cert.Subject.CommonName)
	}
	return workerconn.Identity{TenantID: cert.Subject.Organization[0], WorkerID: cert.Subject.CommonName}, nil
}

// ServerTLS returns the TLS settings of the worker port: execution-controller
// shows its own certificate, and verifies a worker's certificate against the
// worker certificate authority when the worker shows one. A worker that shows
// none reaches only Register; the server refuses its every other call.
func ServerTLS(certPEM, keyPEM, caPEM []byte) (*tls.Config, error) {
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("execution-controller's worker port certificate: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("worker certificate authority: no PEM certificate")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientCAs:    pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

func parseCertificate(certPEM []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.New("no PEM-encoded CERTIFICATE")
	}
	return x509.ParseCertificate(block.Bytes)
}

// StandingTokens are the install's registration tokens, one for each tenant
// it registers workers for. Each is a standing token: used again by every
// registration of its tenant's worker, with no expiry.
type StandingTokens struct {
	tokens []standingToken
}

type standingToken struct {
	token  []byte
	tenant string
}

var _ ports.RegistrationTokens = StandingTokens{}

// tenantName is the form of a tenant a standing token may name: a lowercase
// DNS label, which a Kubernetes Secret key, a namespace and a storage folder
// can all carry.
var tenantName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// NewStandingTokens returns the standing tokens byTenant names, each
// registering workers for its tenant. It refuses no token at all, an empty
// token, a tenant that is not a lowercase DNS label, and one token named for
// two tenants, which could not say whose worker registers with it.
func NewStandingTokens(byTenant map[string]string) (StandingTokens, error) {
	if len(byTenant) == 0 {
		return StandingTokens{}, errors.New("no registration token")
	}
	tenants := make([]string, 0, len(byTenant))
	for tenant := range byTenant {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	tokenOf := map[string]string{}
	out := StandingTokens{tokens: make([]standingToken, 0, len(tenants))}
	for _, tenant := range tenants {
		token := byTenant[tenant]
		if !tenantName.MatchString(tenant) {
			return StandingTokens{}, fmt.Errorf("tenant %q of a registration token is not a lowercase DNS label", tenant)
		}
		if token == "" {
			return StandingTokens{}, fmt.Errorf("the registration token of tenant %s is empty", tenant)
		}
		if other, taken := tokenOf[token]; taken {
			return StandingTokens{}, fmt.Errorf("tenants %s and %s have the same registration token", other, tenant)
		}
		tokenOf[token] = tenant
		out.tokens = append(out.tokens, standingToken{token: []byte(token), tenant: tenant})
	}
	return out, nil
}

// TenantOf compares token with every standing token, each in constant time,
// and returns the tenant of the one it equals.
func (s StandingTokens) TenantOf(token string) (string, bool) {
	tenant, found := "", false
	for _, t := range s.tokens {
		if subtle.ConstantTimeCompare([]byte(token), t.token) == 1 {
			tenant, found = t.tenant, true
		}
	}
	return tenant, found
}
