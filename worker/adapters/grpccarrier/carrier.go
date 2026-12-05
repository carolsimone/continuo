// Package grpccarrier carries the worker's messages to execution-controller
// over gRPC (worker.v1.WorkerConnection), with mutual TLS: the worker trusts
// only the worker certificate authority and shows its own certificate.
package grpccarrier

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Carrier dials execution-controller's worker port at addr. serverName is
// the name execution-controller's certificate must carry.
type Carrier struct {
	addr       string
	serverName string
}

var _ ports.Carrier = (*Carrier)(nil)

// New returns the Carrier of the worker port at addr (host:port), whose
// certificate must name serverName.
func New(addr, serverName string) *Carrier { return &Carrier{addr: addr, serverName: serverName} }

func (c *Carrier) dial(ca []byte, cert *tls.Certificate) (*grpc.ClientConn, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("the worker certificate authority holds no PEM certificate")
	}
	cfg := &tls.Config{RootCAs: pool, ServerName: c.serverName, MinVersion: tls.VersionTLS13}
	if cert != nil {
		cfg.Certificates = []tls.Certificate{*cert}
	}
	return grpc.NewClient(c.addr,
		grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(workerprotocol.MaxMessageBytes),
			grpc.MaxCallSendMsgSize(workerprotocol.MaxMessageBytes),
		),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                workerprotocol.KeepaliveTime,
			Timeout:             workerprotocol.KeepaliveTimeout,
			PermitWithoutStream: true,
		}),
	)
}

// Register calls Register, showing no certificate.
func (c *Carrier) Register(ctx context.Context, ca []byte, workerID, token string, csr []byte) (protocol.Registered, *protocol.Refusal, error) {
	conn, err := c.dial(ca, nil)
	if err != nil {
		return protocol.Registered{}, nil, err
	}
	defer func() { _ = conn.Close() }()
	resp, err := workerv1.NewWorkerConnectionClient(conn).Register(ctx, &workerv1.RegisterRequest{
		WorkerId: workerID, Token: token, CertificateRequest: csr,
	})
	if err != nil {
		return protocol.Registered{}, nil, err
	}
	if r := resp.GetRefusal(); r != nil {
		return protocol.Registered{}, refusalFromProto(r), nil
	}
	reg := resp.GetRegistered()
	if reg == nil {
		return protocol.Registered{}, nil, errors.New("execution-controller answered Register with neither a certificate nor a refusal")
	}
	return protocol.Registered{Certificate: reg.GetCertificate(), TenantID: reg.GetTenantId(), NotAfter: reg.GetNotAfter().AsTime()}, nil, nil
}

// Open opens the control stream, showing id. An error that says
// execution-controller refused the certificate wraps
// ports.ErrCertificateRefused.
func (c *Carrier) Open(ctx context.Context, ca []byte, id identity.Identity) (ports.Stream, error) {
	cert, err := id.TLSCertificate()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ports.ErrCertificateRefused, err)
	}
	conn, err := c.dial(ca, &cert)
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	s, err := workerv1.NewWorkerConnectionClient(conn).Attempts(streamCtx)
	if err != nil {
		cancel()
		_ = conn.Close()
		return nil, classify(err)
	}
	return &stream{s: s, conn: conn, cancel: cancel}, nil
}

// classify wraps ports.ErrCertificateRefused around an error that says
// execution-controller refused the certificate: UNAUTHENTICATED, or a TLS
// alert about the certificate.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) == codes.Unauthenticated {
		return fmt.Errorf("%w: %v", ports.ErrCertificateRefused, err)
	}
	msg := err.Error()
	for _, alert := range []string{"tls: bad certificate", "tls: unknown certificate authority", "tls: expired certificate",
		"tls: certificate required", "tls: unsupported certificate", "tls: revoked certificate"} {
		if strings.Contains(msg, alert) {
			return fmt.Errorf("%w: %v", ports.ErrCertificateRefused, err)
		}
	}
	return err
}

type stream struct {
	s      workerv1.WorkerConnection_AttemptsClient
	conn   *grpc.ClientConn
	cancel context.CancelFunc
}

func (s *stream) Send(m protocol.Outgoing) error {
	out := &workerv1.FromWorker{Protocol: workerprotocol.ProtocolVersion}
	switch {
	case m.Hello != nil:
		h := m.Hello
		out.Body = &workerv1.FromWorker_Hello{Hello: &workerv1.Hello{
			WorkerId: h.WorkerID, Version: h.Version, ProtocolVersions: h.ProtocolVersions, RecipeVersions: h.RecipeVersions,
			JobCapacity: h.JobCapacity, DoneUpTo: h.DoneUpTo,
			Checks: checksToProto(protocol.CheckResults{Ready: h.Ready, FailedCheck: h.FailedCheck,
				ClockOffset: h.ClockOffset, ClockOffsetKnown: h.ClockOffsetKnown}),
		}}
	case m.Heartbeat != nil:
		out.Body = &workerv1.FromWorker_Heartbeat{Heartbeat: &workerv1.Heartbeat{
			SentAt: timestamppb.New(m.Heartbeat.SentAt), RunningJobs: m.Heartbeat.RunningJobs,
			KubernetesAnswers: m.Heartbeat.KubernetesAnswers,
		}}
	case m.Renew != nil:
		out.Body = &workerv1.FromWorker_Renew{Renew: &workerv1.CertificateRequest{CertificateRequest: m.Renew.CertificateRequest}}
	case m.Checks != nil:
		out.Body = &workerv1.FromWorker_Checks{Checks: checksToProto(*m.Checks)}
	default:
		return errors.New("an empty message")
	}
	return classify(s.s.Send(out))
}

// checksToProto is c as the protocol carries it: the clock offset unset
// while the worker has measured none.
func checksToProto(c protocol.CheckResults) *workerv1.CheckResults {
	out := &workerv1.CheckResults{Ready: c.Ready, FailedCheck: c.FailedCheck}
	if c.ClockOffsetKnown {
		out.ClockOffset = durationpb.New(c.ClockOffset)
	}
	return out
}

func (s *stream) Recv() (protocol.Incoming, error) {
	m, err := s.s.Recv()
	if err != nil {
		return protocol.Incoming{}, classify(err)
	}
	switch {
	case m.GetWelcome() != nil:
		w := m.GetWelcome()
		if r := w.GetRefusal(); r != nil {
			return protocol.Incoming{Welcome: &protocol.Welcome{Refusal: refusalFromProto(r)}}, nil
		}
		a := w.GetAccepted()
		if a == nil {
			// A Welcome that holds neither an acceptance nor a refusal is
			// a message this worker does not know, never an acceptance.
			return protocol.Incoming{}, nil
		}
		return protocol.Incoming{Welcome: &protocol.Welcome{Epoch: a.GetEpoch(), DoneUpTo: a.GetDoneUpTo()}}, nil
	case m.GetHeartbeat() != nil:
		return protocol.Incoming{Heartbeat: &protocol.Heartbeat{SentAt: m.GetHeartbeat().GetSentAt().AsTime()}}, nil
	case m.GetIntent() != nil:
		return protocol.Incoming{Intent: &protocol.Intent{Number: m.GetIntent().GetNumber(), Epoch: m.GetIntent().GetEpoch()}}, nil
	case m.GetLeave() != nil:
		l := m.GetLeave()
		return protocol.Incoming{Leave: &protocol.Leave{ReconnectAfter: l.GetReconnectAfter().AsDuration(), Reason: l.GetReason()}}, nil
	case m.GetCertificate() != nil:
		return certificateFromProto(m.GetCertificate()), nil
	}
	return protocol.Incoming{}, nil
}

// certificateFromProto maps an answer to a renewal. One that holds neither a
// certificate nor a refusal is a message this worker does not know.
func certificateFromProto(c *workerv1.Certificate) protocol.Incoming {
	if r := c.GetRefusal(); r != nil {
		return protocol.Incoming{Certificate: &protocol.Certificate{Refusal: refusalFromProto(r)}}
	}
	issued := c.GetIssued()
	if issued == nil {
		return protocol.Incoming{}
	}
	return protocol.Incoming{Certificate: &protocol.Certificate{Issued: &protocol.Registered{
		Certificate: issued.GetCertificate(), TenantID: issued.GetTenantId(), NotAfter: issued.GetNotAfter().AsTime(),
	}}}
}

func (s *stream) Close() {
	s.cancel()
	_ = s.conn.Close()
}

func refusalFromProto(r *workerv1.Refusal) *protocol.Refusal {
	return &protocol.Refusal{Reason: r.GetReason(), Message: r.GetMessage(), UpgradeTo: r.GetUpgradeTo()}
}
