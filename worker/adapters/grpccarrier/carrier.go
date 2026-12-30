// Package grpccarrier carries the worker's messages to execution-controller
// over gRPC (worker.v1.WorkerConnection), with mutual TLS: the worker trusts
// only the worker certificate authority and shows its own certificate. gRPC
// follows HTTPS_PROXY and NO_PROXY and tunnels the connection through the
// proxy with CONNECT, unopened. A certificate the worker certificate authority
// did not sign means a proxy opens the traffic: Register and Open then return
// a *ports.InspectedError, or a *ports.AuthorityChangedError when the
// certificate names that authority as its issuer.
package grpccarrier

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/pkg/workerprotocol/jobsizepb"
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
// the name execution-controller's certificate must carry, and proxy the
// forward proxy the worker dials through, as an error names it.
type Carrier struct {
	addr       string
	serverName string
	proxy      string
}

var _ ports.Carrier = (*Carrier)(nil)

// New returns the Carrier of the worker port at addr (host:port), whose
// certificate must name serverName. proxy is the host:port of the forward
// proxy HTTPS_PROXY names for addr, empty when the worker dials directly; it
// only names the proxy in an *ports.InspectedError.
func New(addr, serverName, proxy string) *Carrier {
	return &Carrier{addr: addr, serverName: serverName, proxy: proxy}
}

func (c *Carrier) dial(ca []byte, cert *tls.Certificate) (*grpc.ClientConn, *inspection, error) {
	authorities, err := parseCertificates(ca)
	if err != nil {
		return nil, nil, err
	}
	pool := x509.NewCertPool()
	for _, a := range authorities {
		pool.AddCert(a)
	}
	// The handshake starts at TLS 1.2, so the certificate of a proxy that
	// speaks no TLS 1.3 is still read and named. Only a TLS 1.3 connection
	// opens (requireTLS13, checked after the certificate): execution-controller
	// speaks TLS 1.3 alone, and only it holds a certificate the worker
	// certificate authority signed.
	cfg := &tls.Config{RootCAs: pool, ServerName: c.serverName, MinVersion: tls.VersionTLS12,
		VerifyConnection: requireTLS13}
	if cert != nil {
		cfg.Certificates = []tls.Certificate{*cert}
	}
	insp := &inspection{roots: pool, authorities: authorities}
	conn, err := grpc.NewClient(c.addr,
		grpc.WithTransportCredentials(inspectingCredentials{TransportCredentials: credentials.NewTLS(cfg), inspection: insp}),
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
	return conn, insp, err
}

// requireTLS13 refuses a connection that negotiated anything but TLS 1.3.
func requireTLS13(cs tls.ConnectionState) error {
	if cs.Version != tls.VersionTLS13 {
		return fmt.Errorf("the connection negotiated %s, and the worker opens TLS 1.3 only", tls.VersionName(cs.Version))
	}
	return nil
}

// parseCertificates reads every PEM certificate of pemBytes.
func parseCertificates(pemBytes []byte) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	for rest := pemBytes; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("read the worker certificate authority: %w", err)
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 {
		return nil, errors.New("the worker certificate authority holds no PEM certificate")
	}
	return certs, nil
}

// inspectedError returns the error of a call whose handshake insp saw refuse
// a certificate the worker certificate authority did not sign: an
// *ports.AuthorityChangedError when the certificate names that authority as
// its issuer, an *ports.InspectedError otherwise, and nil when insp saw none.
func (c *Carrier) inspectedError(insp *inspection) error {
	switch issuer, verdict := insp.result(); verdict {
	case inspected:
		return &ports.InspectedError{Address: c.addr, Proxy: c.proxy, Issuer: issuer}
	case authorityChanged:
		return &ports.AuthorityChangedError{Address: c.addr, Issuer: issuer}
	}
	return nil
}

// verdict is what a refused handshake showed about the certificate it got.
type verdict int

// The zero verdict: no certificate the worker certificate authority did not
// sign.
const (
	// inspected: a certificate signed by someone else, a proxy that opens the
	// traffic.
	inspected verdict = iota + 1
	// authorityChanged: a certificate that names the worker certificate
	// authority as its issuer but that another key signed.
	authorityChanged
)

// inspection notes a certificate that a TLS handshake refused and that the
// worker certificate authority (roots, parsed in authorities) did not sign.
type inspection struct {
	roots       *x509.CertPool
	authorities []*x509.Certificate

	mu      sync.Mutex
	verdict verdict
	issuer  string
}

// note checks the chain a handshake refused against the worker certificate
// authority alone, whatever name it carries and whenever it is valid: a chain
// the authority does not sign comes from someone else, a proxy that opens
// the traffic, unless a certificate of it names the worker certificate
// authority as its issuer: then the authority changed under the same name,
// as a chart that generates a new one does. A chain the authority signs was
// refused for its name or its validity, which is a setting to fix and no
// proxy.
func (s *inspection) note(chain []*x509.Certificate) {
	if len(chain) == 0 {
		return
	}
	intermediates := x509.NewCertPool()
	for _, c := range chain[1:] {
		intermediates.AddCert(c)
	}
	leaf := chain[0]
	_, err := leaf.Verify(x509.VerifyOptions{Roots: s.roots, Intermediates: intermediates,
		CurrentTime: leaf.NotBefore, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		return
	}
	v := inspected
	for _, c := range chain {
		for _, a := range s.authorities {
			if bytes.Equal(c.RawIssuer, a.RawSubject) {
				v = authorityChanged
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.verdict, s.issuer = v, leaf.Issuer.String()
}

// result returns the issuer of the leaf certificate note refused, and what
// that certificate showed.
func (s *inspection) result() (string, verdict) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.issuer, s.verdict
}

// inspectingCredentials are the worker's TLS credentials, which also tell
// inspection about every server certificate a handshake refuses.
type inspectingCredentials struct {
	credentials.TransportCredentials
	inspection *inspection
}

func (c inspectingCredentials) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, raw)
	var refused *tls.CertificateVerificationError
	if errors.As(err, &refused) {
		c.inspection.note(refused.UnverifiedCertificates)
	}
	return conn, info, err
}

func (c inspectingCredentials) Clone() credentials.TransportCredentials {
	return inspectingCredentials{TransportCredentials: c.TransportCredentials.Clone(), inspection: c.inspection}
}

// Register calls Register, showing no certificate.
func (c *Carrier) Register(ctx context.Context, ca []byte, workerID, token string, csr []byte) (protocol.Registered, *protocol.Refusal, error) {
	conn, insp, err := c.dial(ca, nil)
	if err != nil {
		return protocol.Registered{}, nil, err
	}
	defer func() { _ = conn.Close() }()
	resp, err := workerv1.NewWorkerConnectionClient(conn).Register(ctx, &workerv1.RegisterRequest{
		WorkerId: workerID, Token: token, CertificateRequest: csr,
	})
	if err != nil {
		if inspected := c.inspectedError(insp); inspected != nil {
			return protocol.Registered{}, nil, inspected
		}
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
	conn, insp, err := c.dial(ca, &cert)
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	s, err := workerv1.NewWorkerConnectionClient(conn).Attempts(streamCtx)
	if err != nil {
		cancel()
		_ = conn.Close()
		if inspected := c.inspectedError(insp); inspected != nil {
			return nil, inspected
		}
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
	// received is set once Recv has been called: from then on only Recv reads
	// the stream, since gRPC lets one goroutine at a time receive on it.
	received atomic.Bool
}

func (s *stream) Send(m protocol.Outgoing) error {
	out := &workerv1.FromWorker{Protocol: workerprotocol.ProtocolVersion}
	switch {
	case m.Hello != nil:
		h := m.Hello
		hello := &workerv1.Hello{
			WorkerId: h.WorkerID, Version: h.Version, ProtocolVersions: h.ProtocolVersions, RecipeVersions: h.RecipeVersions,
			JobCapacity: h.JobCapacity, DoneUpTo: h.DoneUpTo,
			Checks: checksToProto(h.CheckResults), SentAt: timestampOf(h.SentAt),
		}
		if h.MaxJobSizes != nil {
			hello.MaxJobSizes = jobsizepb.ToProto(*h.MaxJobSizes)
		}
		out.Body = &workerv1.FromWorker_Hello{Hello: hello}
	case m.Heartbeat != nil:
		out.Body = &workerv1.FromWorker_Heartbeat{Heartbeat: &workerv1.Heartbeat{
			SentAt: timestampOf(m.Heartbeat.SentAt), RunningJobs: m.Heartbeat.RunningJobs,
			KubernetesAnswers: m.Heartbeat.KubernetesAnswers,
		}}
	case m.Renew != nil:
		out.Body = &workerv1.FromWorker_Renew{Renew: &workerv1.CertificateRequest{CertificateRequest: m.Renew.CertificateRequest}}
	case m.Checks != nil:
		out.Body = &workerv1.FromWorker_Checks{Checks: checksToProto(*m.Checks)}
	case m.MaxJobSizes != nil:
		out.Body = &workerv1.FromWorker_MaxJobSizes{MaxJobSizes: jobsizepb.ToProto(*m.MaxJobSizes)}
	case m.Progress != nil:
		out.Body = &workerv1.FromWorker_Progress{Progress: progressToProto(*m.Progress)}
	case m.SnapshotDone != nil:
		out.Body = &workerv1.FromWorker_SnapshotDone{SnapshotDone: &workerv1.SnapshotDone{}}
	case m.Exit != nil:
		out.Body = &workerv1.FromWorker_Exit{Exit: exitToProto(*m.Exit)}
	default:
		return errors.New("an empty message")
	}
	err := s.s.Send(out)
	// gRPC answers a Send to a stream execution-controller already ended with
	// io.EOF alone, and keeps why it ended, such as a refused certificate, for
	// the next receive. Before anything receives on the stream (the worker's
	// Hello), that receive is this one's to make, so the Send says why.
	if errors.Is(err, io.EOF) && !s.received.Load() {
		if _, recvErr := s.s.Recv(); recvErr != nil && !errors.Is(recvErr, io.EOF) {
			err = recvErr
		}
	}
	return classify(err)
}

// checksToProto is c as the protocol carries it: the clock offset unset
// while the worker has measured none, and each result's time unset while its
// check has not run.
func checksToProto(c protocol.CheckResults) *workerv1.CheckResults {
	out := &workerv1.CheckResults{Ready: c.Ready, FailedCheck: c.FailedCheck}
	if c.ClockOffsetKnown {
		out.ClockOffset = durationpb.New(c.ClockOffset)
	}
	for _, r := range c.Results {
		out.Results = append(out.Results, &workerv1.CheckResult{Check: string(r.Check), Passed: r.Passed, Problem: r.Problem,
			CheckedAt: timestampOf(r.CheckedAt), Running: r.Running, Off: r.Off})
	}
	return out
}

// timestampOf is t as the protocol carries it, unset when t is the zero time.
func timestampOf(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// timeOf is the time ts carries, the zero time when ts is unset.
func timeOf(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

// heartbeatFromProto is a heartbeat of execution-controller.
func heartbeatFromProto(hb *workerv1.Heartbeat) protocol.Heartbeat {
	return protocol.Heartbeat{SentAt: timeOf(hb.GetSentAt()), WorkerSentAt: timeOf(hb.GetWorkerSentAt()), ReceivedAt: timeOf(hb.GetReceivedAt())}
}

func (s *stream) Recv() (protocol.Incoming, error) {
	s.received.Store(true)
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
		return protocol.Incoming{Welcome: &protocol.Welcome{Epoch: a.GetEpoch(), DoneUpTo: a.GetDoneUpTo(),
			Heartbeat: heartbeatFromProto(a.GetHeartbeat())}}, nil
	case m.GetHeartbeat() != nil:
		hb := heartbeatFromProto(m.GetHeartbeat())
		return protocol.Incoming{Heartbeat: &hb}, nil
	case m.GetIntent() != nil:
		return protocol.Incoming{Intent: intentFromProto(m.GetIntent())}, nil
	case m.GetExitStored() != nil:
		es := m.GetExitStored()
		return protocol.Incoming{ExitStored: &protocol.ExitStored{Attempt: es.GetAttempt(), Digest: es.GetDigest()}}, nil
	case m.GetLeave() != nil:
		l := m.GetLeave()
		return protocol.Incoming{Leave: &protocol.Leave{ReconnectAfter: l.GetReconnectAfter().AsDuration(), Reason: l.GetReason()}}, nil
	case m.GetCertificate() != nil:
		return certificateFromProto(m.GetCertificate()), nil
	case m.GetReadLog() != nil:
		r := m.GetReadLog()
		return protocol.Incoming{ReadLog: &protocol.ReadLog{Request: r.GetRequest(), Attempt: r.GetAttempt(), Location: r.GetLocation()}}, nil
	case m.GetRunChecks() != nil:
		return protocol.Incoming{RunChecks: true}, nil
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
