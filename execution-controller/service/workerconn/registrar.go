// Package workerconn is execution-controller's side of the worker connection:
// registering a worker and holding the leases of the workers whose
// connections this execution-controller instance took.
package workerconn

import (
	"context"
	"errors"
	"fmt"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// Registration is a worker's request to register: its id, its registration
// token and its PEM-encoded certificate request.
type Registration struct {
	WorkerID           string
	Token              string
	CertificateRequest []byte
}

// Registered is the certificate a registration gave the worker, the tenant it
// names and when it stops being valid.
type Registered struct {
	Certificate []byte
	TenantID    string
	NotAfter    time.Time
}

// Registrar registers workers: it checks the token and signs the worker's
// certificate for the tenant the token names.
type Registrar struct {
	tokens   ports.RegistrationTokens
	signer   ports.CertificateSigner
	lifetime time.Duration
}

// NewRegistrar returns a Registrar whose certificates are valid for lifetime.
func NewRegistrar(tokens ports.RegistrationTokens, signer ports.CertificateSigner, lifetime time.Duration) *Registrar {
	return &Registrar{tokens: tokens, signer: signer, lifetime: lifetime}
}

// Register signs the certificate of the worker r names for the tenant its
// token registers it for. A request execution-controller does not accept is
// a refusal, with no certificate signed; an error is execution-controller's
// own failure.
func (g *Registrar) Register(_ context.Context, r Registration) (Registered, *domain.Refusal, error) {
	if !domain.ValidWorkerID(r.WorkerID) {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalWorkerIDInvalid,
			Message: fmt.Sprintf("worker id %q is not 1 to 63 lowercase letters, digits or '-', starting and ending with a letter or a digit", r.WorkerID)}, nil
	}
	tenant, ok := g.tokens.TenantOf(r.Token)
	if !ok {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalTokenRefused,
			Message: "the registration token is not one execution-controller accepts"}, nil
	}
	id := domain.Identity{TenantID: tenant, WorkerID: r.WorkerID}
	cert, notAfter, err := g.signer.Sign(r.CertificateRequest, id, g.lifetime)
	if errors.Is(err, ports.ErrCertificateRequestInvalid) {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalCertificateRequestInvalid,
			Message: err.Error()}, nil
	}
	if err != nil {
		return Registered{}, nil, fmt.Errorf("sign the certificate of worker %s/%s: %w", tenant, r.WorkerID, err)
	}
	return Registered{Certificate: cert, TenantID: tenant, NotAfter: notAfter}, nil, nil
}
