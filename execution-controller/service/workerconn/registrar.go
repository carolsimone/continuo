// Package workerconn is execution-controller's side of the worker connection:
// registering a worker and holding the leases of the workers whose
// connections this execution-controller instance took.
package workerconn

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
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

// Registrar registers workers and renews their certificates: it checks the
// token, refuses a removed worker and signs the worker's certificate for the
// tenant the token, or the connection's certificate, names.
type Registrar struct {
	tokens   ports.RegistrationTokens
	signer   ports.CertificateSigner
	removals repository.WorkerRemovalRepository
	lifetime time.Duration
}

// NewRegistrar returns a Registrar whose certificates are valid for lifetime
// and that refuses the workers removals lists.
func NewRegistrar(tokens ports.RegistrationTokens, signer ports.CertificateSigner, removals repository.WorkerRemovalRepository, lifetime time.Duration) *Registrar {
	return &Registrar{tokens: tokens, signer: signer, removals: removals, lifetime: lifetime}
}

// Register signs the certificate of the worker r names for the tenant its
// token registers it for. A request execution-controller does not accept,
// and a removed worker, is a refusal, with no certificate signed; an error is
// execution-controller's own failure.
func (g *Registrar) Register(ctx context.Context, r Registration) (Registered, *domain.Refusal, error) {
	if !domain.ValidWorkerID(r.WorkerID) {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalWorkerIDInvalid,
			Message: fmt.Sprintf("worker id %q is not 1 to 63 lowercase letters, digits or '-', starting and ending with a letter or a digit", r.WorkerID)}, nil
	}
	tenant, ok := g.tokens.TenantOf(r.Token)
	if !ok {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalTokenRefused,
			Message: "the registration token is not one execution-controller accepts"}, nil
	}
	return g.sign(ctx, domain.Identity{TenantID: tenant, WorkerID: r.WorkerID}, r.CertificateRequest)
}

// Renew signs a new certificate for the worker id names, the worker of the
// connection's certificate, from the PEM-encoded certificate request csr. A
// removed worker and a request it will not sign are refusals.
func (g *Registrar) Renew(ctx context.Context, id domain.Identity, csr []byte) (Registered, *domain.Refusal, error) {
	return g.sign(ctx, id, csr)
}

func (g *Registrar) sign(ctx context.Context, id domain.Identity, csr []byte) (Registered, *domain.Refusal, error) {
	removed, err := g.removals.Removed(ctx, id)
	if err != nil {
		return Registered{}, nil, err
	}
	if removed {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalWorkerRemoved,
			Message: fmt.Sprintf("worker %s of tenant %s was removed", id.WorkerID, id.TenantID)}, nil
	}
	cert, notAfter, err := g.signer.Sign(csr, id, g.lifetime)
	if errors.Is(err, ports.ErrCertificateRequestInvalid) {
		return Registered{}, &domain.Refusal{Reason: model.WorkerConnectionRefusalCertificateRequestInvalid,
			Message: err.Error()}, nil
	}
	if err != nil {
		return Registered{}, nil, fmt.Errorf("sign the certificate of worker %s/%s: %w", id.TenantID, id.WorkerID, err)
	}
	return Registered{Certificate: cert, TenantID: id.TenantID, NotAfter: notAfter}, nil, nil
}
