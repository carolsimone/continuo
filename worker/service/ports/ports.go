// Package ports holds the worker's collaborator interfaces: the carrier of its
// connection to execution-controller and the store of its identity. Adapters
// implement them; the connector depends on them.
package ports

import (
	"context"
	"errors"
	"time"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// ErrCertificateRefused is the error a Carrier returns, wrapped, when
// execution-controller refuses the certificate the worker showed: it expired,
// or another worker certificate authority signed it. The worker registers
// again before its next connection.
var ErrCertificateRefused = errors.New("execution-controller refused the worker's certificate")

// Carrier moves the worker's messages to and from execution-controller.
type Carrier interface {
	// Register sends the registration token and the certificate request csr
	// for workerID, trusting only the worker certificate authority ca, and
	// returns the certificate, or execution-controller's refusal.
	Register(ctx context.Context, ca []byte, workerID, token string, csr []byte) (protocol.Registered, *protocol.Refusal, error)
	// Open opens the control stream, showing id and trusting only ca.
	Open(ctx context.Context, ca []byte, id identity.Identity) (Stream, error)
}

// Stream is one control stream. Send and Recv may run in two goroutines at
// once; Close ends the stream.
type Stream interface {
	Send(protocol.Outgoing) error
	Recv() (protocol.Incoming, error)
	Close()
}

// IdentityStore keeps the worker's key and certificate, so a restarted worker
// is the same worker.
type IdentityStore interface {
	// Load returns the stored identity, empty when none is stored yet.
	Load(ctx context.Context) (identity.Identity, error)
	Save(ctx context.Context, id identity.Identity) error
}

// Observer hears what the worker's connection does, for the worker's own
// metrics.
type Observer interface {
	// Connection tells how one connection ended up.
	Connection(result ConnectionResult)
	// ConnectionOpen tells that a welcomed connection opened (true) or
	// closed (false).
	ConnectionOpen(open bool)
	// IntentTaken tells that the worker took an intent at a current epoch.
	IntentTaken()
	// ClockOffset tells the clock offset the worker measured: its clock
	// minus execution-controller's database clock.
	ClockOffset(d time.Duration)
}

// ConnectionResult is how one connection of the worker ended up.
type ConnectionResult string

const (
	// ConnectionWelcomed: execution-controller welcomed the worker.
	ConnectionWelcomed ConnectionResult = "welcomed"
	// ConnectionRefused: execution-controller answered a refusal.
	ConnectionRefused ConnectionResult = "refused"
	// ConnectionFailed: the connection could not be opened, or ended before
	// Welcome.
	ConnectionFailed ConnectionResult = "failed"
)

// ConnectionResults lists every ConnectionResult.
func ConnectionResults() []ConnectionResult {
	return []ConnectionResult{ConnectionWelcomed, ConnectionRefused, ConnectionFailed}
}

// Registration is what the worker needs to register and to trust
// execution-controller: the registration token and the worker certificate
// authority's certificate.
type Registration struct {
	Token string
	CA    []byte
}

// RegistrationSource reads the worker's Registration.
type RegistrationSource interface {
	Load(ctx context.Context) (Registration, error)
}
