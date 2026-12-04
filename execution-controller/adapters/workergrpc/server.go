// Package workergrpc serves the worker connection (worker.v1.WorkerConnection)
// on execution-controller's worker port: mutual TLS that execution-controller
// ends itself, Register for a worker that shows no certificate yet, and the
// control stream of a worker that shows one.
package workergrpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/pki"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// releaseTimeout bounds the write that releases a worker's lease after its
// connection closed; the connection's own context has ended by then.
const releaseTimeout = 10 * time.Second

// Server serves the worker port. Start blocks serving the listener and
// Shutdown closes every control stream and stops the server, so a caller can
// run Start in one goroutine and Shutdown from a shutdown handler.
type Server struct {
	workerv1.UnimplementedWorkerConnectionServer
	grpcServer *grpc.Server
	listener   net.Listener
	registrar  *workerconn.Registrar
	sessions   *workerconn.Sessions
	logger     *slog.Logger

	heartbeat time.Duration
	silence   time.Duration

	stopping chan struct{}
	stopOnce sync.Once
}

// Option changes how NewServer builds a Server.
type Option func(*Server)

// WithHeartbeat replaces the heartbeat interval and the silence after which
// the server closes a control stream (workerprotocol.HeartbeatInterval and
// workerprotocol.SilenceLimit).
func WithHeartbeat(interval, silence time.Duration) Option {
	return func(s *Server) { s.heartbeat, s.silence = interval, silence }
}

// NewServer listens on the TCP address addr (":50057"; port 0 picks a free
// one) with the TLS settings tlsConfig and returns a server ready to Start.
func NewServer(addr string, tlsConfig *tls.Config, registrar *workerconn.Registrar, sessions *workerconn.Sessions, logger *slog.Logger, opts ...Option) (*Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on the worker port: %w", err)
	}
	s := &Server{listener: lis, registrar: registrar, sessions: sessions, logger: logger,
		heartbeat: workerprotocol.HeartbeatInterval, silence: workerprotocol.SilenceLimit, stopping: make(chan struct{})}
	for _, o := range opts {
		o(s)
	}
	s.grpcServer = grpc.NewServer(
		grpc.Creds(credentials.NewTLS(tlsConfig)),
		grpc.MaxRecvMsgSize(workerprotocol.MaxMessageBytes),
		grpc.MaxSendMsgSize(workerprotocol.MaxMessageBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    workerprotocol.KeepaliveTime,
			Timeout: workerprotocol.KeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             workerprotocol.KeepaliveMinTime,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(requireWorkerCertificateUnary),
		grpc.ChainStreamInterceptor(requireWorkerCertificateStream),
	)
	workerv1.RegisterWorkerConnectionServer(s.grpcServer, s)
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string { return s.listener.Addr().String() }

// Start serves the worker port until Shutdown is called, then returns nil.
func (s *Server) Start() error {
	s.logger.Info("Starting the worker port", "addr", s.Addr())
	if err := s.grpcServer.Serve(s.listener); err != nil {
		return fmt.Errorf("serve the worker port: %w", err)
	}
	return nil
}

// Shutdown closes every control stream, which releases its worker's lease,
// and stops the server; it stops waiting for calls in flight when ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down the worker port")
	s.stopOnce.Do(func() { close(s.stopping) })
	done := make(chan struct{})
	go func() {
		s.grpcServer.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		s.grpcServer.Stop()
		<-done
	}
	return nil
}

// identityKey is the context key under which the interceptors place the
// worker the connection's certificate names.
type identityKey struct{}

// registerMethod is the one method a caller without a worker certificate may
// call.
var registerMethod = workerv1.WorkerConnection_Register_FullMethodName

func requireWorkerCertificateUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if info.FullMethod == registerMethod {
		return handler(ctx, req)
	}
	id, err := certifiedWorker(ctx)
	if err != nil {
		return nil, err
	}
	return handler(context.WithValue(ctx, identityKey{}, id), req)
}

func requireWorkerCertificateStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	id, err := certifiedWorker(ss.Context())
	if err != nil {
		return err
	}
	return handler(srv, &identifiedStream{ServerStream: ss, ctx: context.WithValue(ss.Context(), identityKey{}, id)})
}

type identifiedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *identifiedStream) Context() context.Context { return s.ctx }

// certifiedWorker returns the worker named by the certificate the caller
// showed, which TLS verified against the worker certificate authority. A
// caller that showed none, or one that names no worker, is UNAUTHENTICATED.
func certifiedWorker(ctx context.Context) (domain.Identity, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return domain.Identity{}, status.Error(codes.Unauthenticated, "a worker certificate is required")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.PeerCertificates) == 0 {
		return domain.Identity{}, status.Error(codes.Unauthenticated, "a worker certificate is required: register first")
	}
	id, err := pki.IdentityOf(info.State.PeerCertificates[0])
	if err != nil {
		return domain.Identity{}, status.Errorf(codes.Unauthenticated, "the certificate names no worker: %v", err)
	}
	return id, nil
}

func identityFrom(ctx context.Context) domain.Identity {
	id, _ := ctx.Value(identityKey{}).(domain.Identity)
	return id
}

func peerAddress(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return ""
}

// Register signs a worker's certificate for the tenant its token names. A
// request execution-controller does not accept is answered with a Refusal.
func (s *Server) Register(ctx context.Context, req *workerv1.RegisterRequest) (*workerv1.RegisterResponse, error) {
	got, refusal, err := s.registrar.Register(ctx, workerconn.Registration{
		WorkerID: req.GetWorkerId(), Token: req.GetToken(), CertificateRequest: req.GetCertificateRequest(),
	})
	from := peerAddress(ctx)
	if err != nil {
		s.logger.Error("Worker registration failed", "worker", req.GetWorkerId(), "from", from, "error", err)
		return nil, status.Error(codes.Internal, "execution-controller could not register the worker")
	}
	if refusal != nil {
		s.logger.Warn("Worker registration refused", "worker", req.GetWorkerId(), "from", from,
			"reason", string(refusal.Reason), "message", refusal.Message)
		return &workerv1.RegisterResponse{Result: &workerv1.RegisterResponse_Refusal{Refusal: refusalToProto(refusal)}}, nil
	}
	s.logger.Info("Worker registered", "tenant", got.TenantID, "worker", req.GetWorkerId(), "from", from,
		"not_after", got.NotAfter)
	return &workerv1.RegisterResponse{Result: &workerv1.RegisterResponse_Registered{Registered: &workerv1.Registered{
		Certificate: got.Certificate, TenantId: got.TenantID, NotAfter: timestamppb.New(got.NotAfter),
	}}}, nil
}

// Attempts runs one worker's control stream: Hello, then Welcome or a
// refusal, then heartbeats both ways until the worker leaves, a side misses
// three heartbeats, or execution-controller shuts down. The worker's lease is
// taken at Welcome and released when the stream ends.
func (s *Server) Attempts(stream workerv1.WorkerConnection_AttemptsServer) error {
	ctx := stream.Context()
	id := identityFrom(ctx)
	from := peerAddress(ctx)
	log := s.logger.With("tenant", id.TenantID, "worker", id.WorkerID, "from", from, "instance", s.sessions.Instance())

	msgs := make(chan *workerv1.FromWorker)
	recvErr := make(chan error, 1)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case msgs <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	silence := time.NewTimer(s.silence)
	defer silence.Stop()
	var first *workerv1.FromWorker
	select {
	case first = <-msgs:
	case err := <-recvErr:
		log.Info("Worker left before Hello", "error", err)
		return nil
	case <-silence.C:
		log.Warn("Worker sent no Hello", "waited", s.silence)
		return nil
	case <-s.stopping:
		return nil
	}

	hello := first.GetHello()
	if hello == nil {
		r := &domain.Refusal{Reason: model.WorkerConnectionRefusalHelloExpected, Message: "the first message of the control stream must be Hello"}
		return s.refuse(stream, log, r)
	}
	lease, refusal, err := s.sessions.Open(ctx, id, helloFromProto(hello), from)
	if err != nil {
		log.Error("Taking the worker's lease failed", "error", err)
		return status.Error(codes.Unavailable, "execution-controller could not take the worker's lease; connect again")
	}
	if refusal != nil {
		return s.refuse(stream, log, refusal)
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		if err := s.sessions.Close(releaseCtx, lease); err != nil {
			log.Error("Releasing the worker's lease failed", "epoch", lease.Epoch, "error", err)
		}
	}()
	if err := stream.Send(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Welcome{
		Welcome: &workerv1.Welcome{Result: &workerv1.Welcome_Accepted{Accepted: &workerv1.Accepted{
			Epoch: lease.Epoch, DoneUpTo: lease.DoneUpTo,
		}}},
	}}); err != nil {
		log.Info("Worker connection closed before Welcome", "error", err)
		return nil
	}
	log.Info("Worker connected", "epoch", lease.Epoch, "version", hello.GetVersion(),
		"job_capacity", hello.GetJobCapacity(), "ready", hello.GetChecks().GetReady())

	return s.converse(ctx, stream, log.With("epoch", lease.Epoch), msgs, recvErr, silence)
}

// converse exchanges heartbeats on an accepted control stream until it ends.
// A sender goroutine makes every Send after Welcome, so a Send that blocks (a
// worker that stopped reading and filled the stream's flow-control window)
// never keeps this loop from closing the stream at the silence limit;
// returning ends the stream, which ends the blocked Send.
func (s *Server) converse(ctx context.Context, stream workerv1.WorkerConnection_AttemptsServer, log *slog.Logger,
	msgs <-chan *workerv1.FromWorker, recvErr <-chan error, silence *time.Timer) error {
	ticker := time.NewTicker(s.heartbeat)
	defer ticker.Stop()
	silence.Reset(s.silence)
	beats := make(chan *workerv1.ToWorker, 1)
	sendErr := make(chan error, 1)
	defer close(beats)
	go func() {
		for m := range beats {
			if err := stream.Send(m); err != nil {
				sendErr <- err
				return
			}
		}
	}()
	for {
		select {
		case m := <-msgs:
			silence.Reset(s.silence)
			if hb := m.GetHeartbeat(); hb != nil {
				log.Debug("Worker heartbeat", "running_jobs", hb.GetRunningJobs(), "kubernetes_answers", hb.GetKubernetesAnswers())
			} else {
				log.Warn("Worker sent a message this protocol does not expect now", "message", fmt.Sprintf("%T", m.GetBody()))
			}
		case err := <-recvErr:
			if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
				log.Info("Worker connection closed")
			} else {
				log.Info("Worker connection closed", "error", err)
			}
			return nil
		case <-ticker.C:
			// A heartbeat still waiting for the sender is not queued twice.
			select {
			case beats <- &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Heartbeat{
				Heartbeat: &workerv1.Heartbeat{SentAt: timestamppb.New(s.sessions.Now())},
			}}:
			default:
			}
		case err := <-sendErr:
			log.Info("Worker connection closed", "error", err)
			return nil
		case <-silence.C:
			log.Warn("Worker missed its heartbeats; closing its connection", "silent_for", s.silence)
			return nil
		case <-s.stopping:
			log.Info("Closing the worker connection: execution-controller is shutting down")
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

func (s *Server) refuse(stream workerv1.WorkerConnection_AttemptsServer, log *slog.Logger, r *domain.Refusal) error {
	log.Warn("Worker refused", "reason", string(r.Reason), "message", r.Message, "upgrade_to", r.UpgradeTo)
	if err := stream.Send(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Welcome{
		Welcome: &workerv1.Welcome{Result: &workerv1.Welcome_Refusal{Refusal: refusalToProto(r)}},
	}}); err != nil {
		log.Info("Worker connection closed before its refusal was sent", "error", err)
	}
	return nil
}

func refusalToProto(r *domain.Refusal) *workerv1.Refusal {
	return &workerv1.Refusal{Reason: string(r.Reason), Message: r.Message, UpgradeTo: r.UpgradeTo}
}

func helloFromProto(h *workerv1.Hello) domain.Hello {
	return domain.Hello{
		WorkerID:         h.GetWorkerId(),
		Version:          h.GetVersion(),
		ProtocolVersions: h.GetProtocolVersions(),
		RecipeVersions:   h.GetRecipeVersions(),
		JobCapacity:      h.GetJobCapacity(),
		DoneUpTo:         h.GetDoneUpTo(),
		Ready:            h.GetChecks().GetReady(),
		FailedCheck:      h.GetChecks().GetFailedCheck(),
	}
}
