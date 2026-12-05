// Package workergrpc serves the worker connection (worker.v1.WorkerConnection)
// on execution-controller's worker port: mutual TLS that execution-controller
// ends itself, Register for a worker that shows no certificate yet, and the
// control stream of a worker that shows one: heartbeats, certificate renewal,
// Leave at the connection's maximum age and at shutdown, closing a connection
// whose lease was lost, and counting a takeover.
package workergrpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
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
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// releaseTimeout bounds the write that releases a worker's lease after its
// connection closed, and the write that counts a takeover; the connection's
// own context may have ended by then.
const releaseTimeout = 10 * time.Second

// sendQueue is how many messages may wait for a control stream's sender. A
// worker that leaves that many unread has stopped reading, and its connection
// is closed.
const sendQueue = 8

// Server serves the worker port. Start blocks serving the listener and
// Shutdown sends Leave to every control stream, spread over a window, and
// stops the server, so a caller can run Start in one goroutine and Shutdown
// from a shutdown handler.
type Server struct {
	workerv1.UnimplementedWorkerConnectionServer
	grpcServer *grpc.Server
	listener   net.Listener
	registrar  *workerconn.Registrar
	sessions   *workerconn.Sessions
	logger     *slog.Logger

	heartbeat     time.Duration
	silence       time.Duration
	takeoverWatch time.Duration
	leaveWindow   time.Duration
	leaveGrace    time.Duration
	maxAge        func() time.Duration

	stopping chan struct{}
	stopOnce sync.Once

	// mu guards live, the control streams past Welcome, each of which
	// Shutdown asks to leave.
	mu   sync.Mutex
	live map[*leaver]struct{}
}

// leaver is one control stream past Welcome: leave is closed when the
// instance asks it to leave.
type leaver struct {
	leave chan struct{}
	once  sync.Once
}

func (l *leaver) ask() { l.once.Do(func() { close(l.leave) }) }

// Option changes how NewServer builds a Server.
type Option func(*Server)

// WithHeartbeat replaces the heartbeat interval and the silence after which
// the server closes a control stream (workerprotocol.HeartbeatInterval and
// workerprotocol.SilenceLimit).
func WithHeartbeat(interval, silence time.Duration) Option {
	return func(s *Server) { s.heartbeat, s.silence = interval, silence }
}

// WithTakeoverWatch replaces how long a connection that lost the worker's
// lease to a newer one stays open to watch for a takeover
// (domain.TakeoverWatch).
func WithTakeoverWatch(d time.Duration) Option { return func(s *Server) { s.takeoverWatch = d } }

// WithLeave replaces the window Shutdown spreads its Leaves over and how long
// a connection that got Leave may stay open (domain.LeaveWindow and
// domain.LeaveGrace).
func WithLeave(window, grace time.Duration) Option {
	return func(s *Server) { s.leaveWindow, s.leaveGrace = window, grace }
}

// WithMaxConnectionAge replaces how each connection's maximum age is picked
// (domain.ConnectionMaxAge with a random point).
func WithMaxConnectionAge(age func() time.Duration) Option { return func(s *Server) { s.maxAge = age } }

// NewServer listens on the TCP address addr (":50057"; port 0 picks a free
// one) with the TLS settings tlsConfig and returns a server ready to Start.
func NewServer(addr string, tlsConfig *tls.Config, registrar *workerconn.Registrar, sessions *workerconn.Sessions, logger *slog.Logger, opts ...Option) (*Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on the worker port: %w", err)
	}
	s := &Server{listener: lis, registrar: registrar, sessions: sessions, logger: logger,
		heartbeat: workerprotocol.HeartbeatInterval, silence: workerprotocol.SilenceLimit,
		takeoverWatch: domain.TakeoverWatch, leaveWindow: domain.LeaveWindow, leaveGrace: domain.LeaveGrace,
		maxAge:   func() time.Duration { return domain.ConnectionMaxAge(rand.Float64()) },
		stopping: make(chan struct{}), live: map[*leaver]struct{}{}}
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

// Shutdown asks every control stream to leave, spread over the leave window
// (at most half the time ctx leaves), takes no new one, and stops the server
// once every stream ended; each stream that ends releases its worker's lease.
// It stops waiting for calls in flight when ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down the worker port")
	s.stopOnce.Do(func() { close(s.stopping) })
	s.mu.Lock()
	streams := make([]*leaver, 0, len(s.live))
	for l := range s.live {
		streams = append(streams, l)
	}
	s.mu.Unlock()
	rand.Shuffle(len(streams), func(i, j int) { streams[i], streams[j] = streams[j], streams[i] })
	window := s.leaveWindow
	if deadline, ok := ctx.Deadline(); ok {
		window = max(min(window, time.Until(deadline)/2), 0)
	}
	go func() {
		start := time.Now()
		for i, offset := range domain.LeaveOffsets(len(streams), window) {
			t := time.NewTimer(time.Until(start.Add(offset)))
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
			}
			streams[i].ask()
		}
	}()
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
	conn, refusal, err := s.sessions.Open(ctx, id, helloFromProto(hello), from)
	if err != nil {
		log.Error("Taking the worker's lease failed", "error", err)
		return status.Error(codes.Unavailable, "execution-controller could not take the worker's lease; connect again")
	}
	if refusal != nil {
		return s.refuse(stream, log, refusal)
	}
	lease := conn.Lease
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		if err := s.sessions.Close(releaseCtx, conn); err != nil {
			log.Error("Releasing the worker's lease failed", "epoch", lease.Epoch, "error", err)
		}
	}()
	if err := stream.Send(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Welcome{
		Welcome: &workerv1.Welcome{Result: &workerv1.Welcome_Accepted{Accepted: &workerv1.Accepted{
			Epoch: lease.Epoch, DoneUpTo: lease.DoneUpTo,
		}}},
	}}); err != nil {
		log.Info("Worker connection closed before Welcome", "epoch", lease.Epoch, "error", err)
		return nil
	}
	log.Info("Worker connected", "epoch", lease.Epoch, "version", hello.GetVersion(),
		"job_capacity", hello.GetJobCapacity(), "ready", hello.GetChecks().GetReady())
	l := s.track()
	defer s.untrack(l)

	return s.converse(ctx, stream, log.With("epoch", lease.Epoch), id, conn, l, msgs, recvErr, silence)
}

// track adds a control stream past Welcome to the streams Shutdown asks to
// leave; a stream that joins once Shutdown began is asked at once.
func (s *Server) track() *leaver {
	l := &leaver{leave: make(chan struct{})}
	s.mu.Lock()
	s.live[l] = struct{}{}
	s.mu.Unlock()
	select {
	case <-s.stopping:
		l.ask()
	default:
	}
	return l
}

func (s *Server) untrack(l *leaver) {
	s.mu.Lock()
	delete(s.live, l)
	s.mu.Unlock()
}

// converse runs an accepted control stream until it ends: it exchanges
// heartbeats, renews the worker's certificate when asked, and sends Leave
// when the connection reaches its maximum age or the instance asks it to
// leave, closing it if the worker has not left within the leave grace. When
// conn loses the worker's lease it closes the stream: at once for a removed
// worker; for a lease a newer connection took, after watching the stream for
// the takeover watch, and when a message arrived in that time and the stream
// is still open, it counts a takeover and logs both connections' source
// addresses.
//
// A sender goroutine makes every Send after Welcome, so a Send that blocks (a
// worker that stopped reading and filled the stream's flow-control window)
// never keeps this loop from closing the stream; returning ends the stream,
// which ends the blocked Send.
func (s *Server) converse(ctx context.Context, stream workerv1.WorkerConnection_AttemptsServer, log *slog.Logger,
	id domain.Identity, conn *workerconn.Connection, l *leaver,
	msgs <-chan *workerv1.FromWorker, recvErr <-chan error, silence *time.Timer) error {
	ticker := time.NewTicker(s.heartbeat)
	defer ticker.Stop()
	silence.Reset(s.silence)
	out := make(chan *workerv1.ToWorker, sendQueue)
	sendErr := make(chan error, 1)
	defer close(out)
	go func() {
		for m := range out {
			if err := stream.Send(m); err != nil {
				sendErr <- err
				return
			}
		}
	}()
	queue := func(m *workerv1.ToWorker) bool {
		select {
		case out <- m:
			return true
		default:
			log.Warn("Worker stopped reading; closing its connection", "unread", sendQueue)
			return false
		}
	}
	maxAge := time.NewTimer(s.maxAge())
	defer maxAge.Stop()
	leave := l.leave
	var leaving <-chan time.Time
	// watch fires at the end of the takeover watch, once a newer connection
	// took the lease; seen records whether a message arrived since.
	var watch <-chan time.Time
	seen := false
	sendLeave := func(reason model.WorkerLeaveReason) bool {
		log.Info("Asking the worker to leave", "reason", string(reason), "reconnect_after", domain.LeaveReconnectAfter)
		leaving = time.After(s.leaveGrace)
		return queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Leave{Leave: &workerv1.Leave{
			ReconnectAfter: durationpb.New(domain.LeaveReconnectAfter), Reason: string(reason),
		}}})
	}
	for {
		select {
		case m := <-msgs:
			silence.Reset(s.silence)
			if watch != nil {
				seen = true
			}
			switch {
			case m.GetHeartbeat() != nil:
				hb := m.GetHeartbeat()
				log.Debug("Worker heartbeat", "running_jobs", hb.GetRunningJobs(), "kubernetes_answers", hb.GetKubernetesAnswers())
			case m.GetRenew() != nil && watch == nil:
				if !s.renew(ctx, log, id, m.GetRenew(), queue) {
					return nil
				}
			default:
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
			if watch == nil && !queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Heartbeat{
				Heartbeat: &workerv1.Heartbeat{SentAt: timestamppb.New(s.sessions.Now())},
			}}) {
				return nil
			}
		case err := <-sendErr:
			log.Info("Worker connection closed", "error", err)
			return nil
		case <-silence.C:
			log.Warn("Worker missed its heartbeats; closing its connection", "silent_for", s.silence)
			return nil
		case loss := <-conn.Lost():
			if loss == domain.LossRemoved {
				log.Warn("Worker removed; closing its connection")
				return nil
			}
			log.Info("A newer connection took the worker's lease; watching this connection for a takeover", "watch", s.takeoverWatch)
			watch = time.After(s.takeoverWatch)
		case <-watch:
			if seen {
				s.countTakeover(log, id)
			} else {
				log.Info("Closing the worker connection: a newer connection holds the worker's lease")
			}
			return nil
		case <-maxAge.C:
			if watch == nil && leaving == nil && !sendLeave(model.WorkerLeaveReasonConnectionMaxAge) {
				return nil
			}
		case <-leave:
			leave = nil
			if leaving == nil && !sendLeave(model.WorkerLeaveReasonShutdown) {
				return nil
			}
		case <-leaving:
			log.Info("Closing the worker connection: the worker did not leave", "waited", s.leaveGrace)
			return nil
		case <-ctx.Done():
			log.Info("Worker connection closed")
			return nil
		}
	}
}

// renew answers a certificate request with a certificate for the worker of
// the connection, or a refusal; it reports false when the answer could not be
// queued.
func (s *Server) renew(ctx context.Context, log *slog.Logger, id domain.Identity, req *workerv1.CertificateRequest,
	queue func(*workerv1.ToWorker) bool) bool {
	got, refusal, err := s.registrar.Renew(ctx, id, req.GetCertificateRequest())
	if err != nil {
		log.Error("Renewing the worker's certificate failed", "error", err)
		return true
	}
	answer := &workerv1.Certificate{}
	if refusal != nil {
		log.Warn("Worker certificate renewal refused", "reason", string(refusal.Reason), "message", refusal.Message)
		answer.Result = &workerv1.Certificate_Refusal{Refusal: refusalToProto(refusal)}
	} else {
		log.Info("Worker certificate renewed", "not_after", got.NotAfter)
		answer.Result = &workerv1.Certificate_Issued{Issued: &workerv1.Registered{
			Certificate: got.Certificate, TenantId: got.TenantID, NotAfter: timestamppb.New(got.NotAfter),
		}}
	}
	return queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Certificate{Certificate: answer}})
}

// countTakeover counts a takeover of the worker id names and logs the source
// addresses of both connections: this one (in log) and the newer one.
func (s *Server) countTakeover(log *slog.Logger, id domain.Identity) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	holder, err := s.sessions.CountTakeover(ctx, id)
	if err != nil {
		log.Error("Worker taken over: two processes hold the worker's key; counting the takeover failed", "error", err)
		return
	}
	log.Error("Worker taken over: two processes hold the worker's key; closing the older connection",
		"new_from", holder.FromAddress, "new_instance", holder.Instance, "new_epoch", holder.Epoch)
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
