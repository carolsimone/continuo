package ports

import (
	"errors"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// RegistrationTokens decides which tenant a registration token registers a
// worker for.
type RegistrationTokens interface {
	// TenantOf returns the tenant token registers a worker for, and false for
	// a token execution-controller does not accept.
	TenantOf(token string) (string, bool)
}

// ErrCertificateRequestInvalid is the error a CertificateSigner returns for a
// certificate request it will not sign: one that does not parse, whose
// signature does not verify, or whose key is of a kind it does not take.
var ErrCertificateRequestInvalid = errors.New("certificate request invalid")

// CertificateSigner signs a worker's certificate with the install's worker
// certificate authority.
type CertificateSigner interface {
	// Sign signs the PEM-encoded certificate request csr as a certificate
	// that names id and is valid for lifetime, and returns it PEM-encoded with
	// the time it stops being valid. A request it will not sign is
	// ErrCertificateRequestInvalid.
	Sign(csr []byte, id workerconn.Identity, lifetime time.Duration) ([]byte, time.Time, error)
}

// RemovalSignal wakes when a worker was removed: a row was committed to the
// deny list (worker_removals). Its channel holds at most one pending signal.
type RemovalSignal interface {
	Wake() <-chan struct{}
}
