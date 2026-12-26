// Package ports holds the worker's collaborator interfaces: the carrier of its
// connection to execution-controller and the store of its identity. Adapters
// implement them; the connector depends on them.
package ports

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
)

// ErrCertificateRefused is the error a Carrier returns, wrapped, when
// execution-controller refuses the certificate the worker showed: it expired,
// or another worker certificate authority signed it. The worker registers
// again before its next connection.
var ErrCertificateRefused = errors.New("execution-controller refused the worker's certificate")

// InspectedError is the error a Carrier returns when the
// certificate the worker received on its way to execution-controller was not
// signed by the worker certificate authority: a proxy opens the traffic, so
// the connection never opens. Address is execution-controller's address,
// Proxy the forward proxy the worker dials through (empty when none), and
// Issuer the authority named in the certificate the worker received, which
// usually names the proxy's product.
type InspectedError struct {
	Address string
	Proxy   string
	Issuer  string
}

func (e *InspectedError) Error() string {
	msg := fmt.Sprintf("a proxy inspects traffic to %s; add it to the inspection exclusion list", e.Address)
	var details []string
	if e.Proxy != "" {
		details = append(details, "proxy "+e.Proxy)
	}
	if e.Issuer != "" {
		details = append(details, fmt.Sprintf("the certificate received is issued by %q", e.Issuer))
	}
	if len(details) > 0 {
		msg += " (" + strings.Join(details, "; ") + ")"
	}
	return msg
}

// AuthorityChangedError is the error a Carrier returns when the certificate
// the worker received names the worker certificate authority it trusts as
// its issuer, but another key signed it: the worker certificate authority
// changed and the worker still holds the old one, so the connection never
// opens. Address is execution-controller's address, and Issuer the name the
// certificate gives its issuer.
type AuthorityChangedError struct {
	Address string
	Issuer  string
}

func (e *AuthorityChangedError) Error() string {
	return fmt.Sprintf("the certificate of %s names the worker certificate authority %q but another key signed it: "+
		"the worker certificate authority changed, so put its current ca.crt in the worker's registration Secret", e.Address, e.Issuer)
}

// Carrier moves the worker's messages to and from execution-controller.
type Carrier interface {
	// Register sends the registration token and the certificate request csr
	// for workerID, trusting only the worker certificate authority ca, and
	// returns the certificate, or execution-controller's refusal. Register
	// and Open return an *InspectedError when a proxy opens the traffic, and
	// an *AuthorityChangedError when the worker certificate authority changed.
	Register(ctx context.Context, ca []byte, workerID, token string, csr []byte) (protocol.Registered, *protocol.Refusal, error)
	// Open opens the control stream, showing id and trusting only ca.
	Open(ctx context.Context, ca []byte, id identity.Identity) (Stream, error)
}

// Stream is one control stream. Send and Recv may run in two goroutines at
// once.
type Stream interface {
	Send(protocol.Outgoing) error
	Recv() (protocol.Incoming, error)
	// Close ends the stream, and a Send or Recv that blocks on it returns;
	// closing it again does nothing.
	Close()
	// Deliver hands execution-controller one file of an attempt, of kind
	// (pkg/workerprotocol.FileKindLog or FileKindOutput, with the id the
	// recipe gives an output and the stamps the worker made of it), on the
	// stream's connection, and returns where it was stored, or
	// execution-controller's refusal.
	Deliver(ctx context.Context, attempt, kind, file string, body io.Reader, stamps []stamp.Made) (location, refused string, err error)
	// AnswerRead answers execution-controller's ReadLog on the stream's
	// connection (LogReader.AnswerRead).
	AnswerRead(ctx context.Context, attempt, request string, body io.Reader, problem string) (refused string, err error)
	// Fetch asks execution-controller for one input of an attempt on the
	// stream's connection (Files.Fetch).
	Fetch(ctx context.Context, attempt, file, have string) (Fetched, error)
	// Output opens the Output call of one container of an attempt on the
	// stream's connection (OutputSender.OpenOutput).
	Output(ctx context.Context, attempt, container string, startedAt time.Time) (OutputCall, OutputOpened, error)
	// Numbers opens the Numbers call of an attempt on the stream's connection
	// (NumbersSender.OpenNumbers).
	Numbers(ctx context.Context, attempt string) (call NumbersCall, refused string, err error)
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

// Status hears what the worker shows about its own connection to whoever
// runs it.
type Status interface {
	// ConnectionOpen tells that a welcomed connection opened (true) or
	// closed (false).
	ConnectionOpen(open bool)
	// Problem tells what keeps the worker from connecting: the message of the
	// *InspectedError or *AuthorityChangedError after each connection that
	// ended with one, and empty after any other connection that failed or was
	// refused, and once a connection is welcomed.
	Problem(problem string)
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
	// ConnectionInspected: a proxy opened the traffic, so the connection never
	// opened (*InspectedError).
	ConnectionInspected ConnectionResult = "inspected"
)

// ConnectionResults lists every ConnectionResult.
func ConnectionResults() []ConnectionResult {
	return []ConnectionResult{ConnectionWelcomed, ConnectionRefused, ConnectionFailed, ConnectionInspected}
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
