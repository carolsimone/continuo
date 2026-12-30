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
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/pki"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/service/quotas"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerfiles"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/pgtext"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/pkg/workerprotocol/jobsizepb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// writeTimeout bounds the write that releases a worker's lease after its
// connection closed, and the write that counts a takeover; the connection's
// own context may have ended by then.
const writeTimeout = 10 * time.Second

// sendQueue is how many messages may wait for a control stream's sender. A
// worker that leaves that many unread has stopped reading, and its connection
// is closed; intents fill it only up to intentRoom places short of full.
const sendQueue = 32

// Pacing is how the worker port paces its connections.
type Pacing struct {
	// Heartbeat is how often a control stream gets a heartbeat, besides the one
	// that answers each of the worker's, and Silence how long a stream may stay
	// without a message before it is closed.
	Heartbeat, Silence time.Duration
	// TakeoverWatch is how long a connection that lost the worker's lease to
	// a newer one stays open to watch for a takeover.
	TakeoverWatch time.Duration
	// LeaveWindow is the window Shutdown spreads its Leaves over, and
	// LeaveGrace how long a connection that got Leave may stay open.
	LeaveWindow, LeaveGrace time.Duration
	// MaxAge picks each connection's maximum age.
	MaxAge func() time.Duration
	// AcceptPerSecond and AcceptBurst limit how many new TCP connections the
	// worker port accepts: AcceptPerSecond on average, in bursts of
	// AcceptBurst. A connection over the limit waits in the listen queue,
	// before its TLS handshake.
	AcceptPerSecond float64
	AcceptBurst     int
}

// DefaultPacing is the pacing of a running execution-controller: the
// protocol's heartbeat rhythm, the domain's takeover watch, Leave window and
// grace, a maximum age picked by domain.ConnectionMaxAge, and at most 50 new
// connections a second, in bursts of 50, so a burst of reconnects after an
// instance stops cannot overload the instances that remain.
func DefaultPacing() Pacing {
	return Pacing{
		Heartbeat: workerprotocol.HeartbeatInterval, Silence: workerprotocol.SilenceLimit,
		TakeoverWatch: domain.TakeoverWatch, LeaveWindow: domain.LeaveWindow, LeaveGrace: domain.LeaveGrace,
		MaxAge:          func() time.Duration { return domain.ConnectionMaxAge(rand.Float64()) }, //nolint:gosec // G404: the point only spreads connection ages, it guards nothing.
		AcceptPerSecond: 50, AcceptBurst: 50,
	}
}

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
	reports    *workerreports.Service
	files      *workerfiles.Service
	// answers takes the workers' answers to the reads of logs.
	answers *logreads.Service
	output  *liveoutput.Service
	// quotas holds each tenant's worker to its tenant's quota on the calls that
	// carry files, live output and live numbers; nil holds none.
	quotas *quotas.Limiter
	// maxJobSizes takes the maximum Job size each worker tells; nil takes none.
	maxJobSizes *workerconn.MaxJobSizes
	logger      *slog.Logger
	pacing      Pacing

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

// NewServer returns a server ready to Start on lis, the worker port main bound
// before its first outgoing connection, with the TLS settings tlsConfig,
// accepting new connections at the rate pacing allows.
func NewServer(lis net.Listener, tlsConfig *tls.Config, registrar *workerconn.Registrar, sessions *workerconn.Sessions, pacing Pacing, logger *slog.Logger, opts ...Option) *Server {
	s := &Server{listener: newLimitedListener(lis, pacing.AcceptPerSecond, pacing.AcceptBurst),
		registrar: registrar, sessions: sessions, logger: logger, pacing: pacing,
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
	return s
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
	rand.Shuffle(len(streams), func(i, j int) { streams[i], streams[j] = streams[j], streams[i] }) //nolint:gosec // G404: the order only spreads the times the streams are asked to leave, it guards nothing.
	window := s.pacing.LeaveWindow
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
// three heartbeats, or execution-controller shuts down. Welcome carries the
// first heartbeat, so the worker knows how far its clock is off the database's
// before it sends its snapshot and before any intent reaches it. The worker's
// lease is taken at Welcome and released when the stream ends.
func (s *Server) Attempts(wire workerv1.WorkerConnection_AttemptsServer) error {
	stream := &timedStream{WorkerConnection_AttemptsServer: wire, now: s.sessions.Now}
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

	silence := time.NewTimer(s.pacing.Silence)
	defer silence.Stop()
	var first *workerv1.FromWorker
	select {
	case first = <-msgs:
	case err := <-recvErr:
		log.Info("Worker left before Hello", "error", err)
		return nil
	case <-silence.C:
		log.Warn("Worker sent no Hello", "waited", s.pacing.Silence)
		return nil
	case <-s.stopping:
		return nil
	}

	hello := first.GetHello()
	if hello == nil {
		r := &domain.Refusal{Reason: model.WorkerConnectionRefusalHelloExpected, Message: "the first message of the control stream must be Hello"}
		return s.refuse(stream, log, r)
	}
	said := helloFromProto(hello)
	conn, refusal, err := s.sessions.Open(ctx, id, said, from)
	if err != nil {
		log.Error("Taking the worker's lease failed", "error", err)
		return status.Error(codes.Unavailable, "execution-controller could not take the worker's lease; connect again")
	}
	if refusal != nil {
		return s.refuse(stream, log, refusal)
	}
	lease := conn.Lease
	// ended is why the connection ended, which releasing the lease counts;
	// NoDisconnect for a connection never welcomed (the worker counts it as a
	// failed connection) and for the older connection of a takeover, which
	// count none.
	ended := domain.NoDisconnect
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), writeTimeout)
		defer cancel()
		if err := s.sessions.Close(releaseCtx, conn, ended); err != nil {
			log.Error("Releasing the worker's lease failed", "epoch", lease.Epoch, "error", err)
		}
	}()
	if err := stream.Send(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Welcome{
		Welcome: &workerv1.Welcome{Result: &workerv1.Welcome_Accepted{Accepted: &workerv1.Accepted{
			Epoch: lease.Epoch, DoneUpTo: lease.DoneUpTo, Heartbeat: &workerv1.Heartbeat{},
		}}},
	}}); err != nil {
		log.Info("Worker connection closed before Welcome", "epoch", lease.Epoch, "error", err)
		return nil
	}
	log.Info("Worker connected", "epoch", lease.Epoch, "version", hello.GetVersion(),
		"job_capacity", hello.GetJobCapacity(), "ready", hello.GetChecks().GetReady())
	l := s.track()
	defer s.untrack(l)

	ended = s.converse(ctx, stream, log.With("epoch", lease.Epoch), conn, l, msgs, recvErr, silence, said)
	return nil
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

// converse runs an accepted control stream until it ends, and returns why it
// ended: it sends a heartbeat at every heartbeat interval and one more as
// answer to each of the worker's, records the check results and the maximum
// Job size the worker reports, renews the worker's certificate when asked, and sends Leave
// when the connection reaches its maximum age or the instance asks it to
// leave, closing it if the worker has not left within the leave grace. When
// conn loses the worker's lease it closes the stream: at once for a removed
// worker; for a lease a newer connection took, after watching the stream for
// the takeover watch, and when a message arrived in that time and the stream
// is still open, it counts a takeover and logs both connections' source
// addresses, and returns no reason (a takeover is no disconnect); when none
// arrived, the connection broke unseen and the worker replaced it, and it
// returns replaced. Once the lease is lost the stream sends nothing more: no
// heartbeat, no certificate and no intent, since another connection holds
// the lease. A connection that got Leave ended for the Leave's reason,
// whoever closed it.
//
// A sender goroutine makes every Send after Welcome, so a Send that blocks (a
// worker that stopped reading and filled the stream's flow-control window)
// never keeps this loop from closing the stream; returning ends the stream,
// which ends the blocked Send.
func (s *Server) converse(ctx context.Context, stream workerv1.WorkerConnection_AttemptsServer, log *slog.Logger,
	conn *workerconn.Connection, l *leaver,
	msgs <-chan *workerv1.FromWorker, recvErr <-chan error, silence *time.Timer, hello domain.Hello) domain.DisconnectReason {
	id := conn.Lease.Identity
	ticker := time.NewTicker(s.pacing.Heartbeat)
	defer ticker.Stop()
	silence.Reset(s.pacing.Silence)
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
	maxAge := time.NewTimer(s.pacing.MaxAge())
	defer maxAge.Stop()
	leave := l.leave
	var leaving <-chan time.Time
	// left is why the connection ends once a Leave was sent.
	var left domain.DisconnectReason
	// endedFor names why the connection ended for reason: the Leave's reason
	// once a Leave was sent.
	endedFor := func(reason domain.DisconnectReason) domain.DisconnectReason {
		if left != "" {
			return left
		}
		return reason
	}
	// closedBy names why a stream that ended with err ended: the instance's
	// shutdown, the worker closing it, or a failure.
	closedBy := func(err error) domain.DisconnectReason {
		select {
		case <-s.stopping:
			return endedFor(domain.DisconnectShutdown)
		default:
		}
		if err == nil || errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
			return endedFor(domain.DisconnectWorkerClosed)
		}
		return endedFor(domain.DisconnectError)
	}
	// watch fires at the end of the takeover watch, once a newer connection
	// took the lease; seen records whether a message arrived since.
	var watch <-chan time.Time
	seen := false
	// unwritten is the worker's last check report while the database has
	// not taken it: the worker sends a report once, so it is written again
	// at each heartbeat interval until it is stored.
	var unwritten *workerv1.CheckResults
	// untold is the last maximum Job size the worker told, Hello's first,
	// while the database has not taken it, as unwritten.
	untold := hello.MaxJobSizes
	if untold != nil && s.toldMaxJobSize(ctx, log, conn, *untold) {
		untold = nil
	}
	// lost reports whether the connection lost the lease to a newer one, so
	// it sends nothing more.
	lost := func() bool { return watch != nil }
	sendLeave := func(reason model.WorkerLeaveReason) bool {
		log.Info("Asking the worker to leave", "reason", string(reason), "reconnect_after", domain.LeaveReconnectAfter)
		leaving = time.After(s.pacing.LeaveGrace)
		left = domain.DisconnectReasonOfLeave(reason)
		return queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Leave{Leave: &workerv1.Leave{
			ReconnectAfter: durationpb.New(domain.LeaveReconnectAfter), Reason: string(reason),
		}}})
	}
	// heartbeat queues a heartbeat; the stream sets its times as it leaves.
	heartbeat := func() bool {
		return queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Heartbeat{
			Heartbeat: &workerv1.Heartbeat{},
		}})
	}
	// The worker's intents above the higher of the "done up to" execution-controller
	// saved and the one the worker said in Hello are sent once Welcome went.
	intents := &outbox{sessions: s.sessions, conn: conn, log: log,
		sentUpTo: max(conn.Lease.DoneUpTo, hello.DoneUpTo), due: true}
	snap := &snapshot{}
	exits := newExits()
	for {
		var retry <-chan time.Time
		if !lost() && intents.flush(ctx, out) {
			retry = time.After(intentRetry)
		}
		select {
		case <-retry:
		case <-conn.Wake():
			intents.due = true
		case m := <-msgs:
			silence.Reset(s.pacing.Silence)
			if lost() {
				seen = true
			}
			switch {
			case m.GetHeartbeat() != nil:
				hb := m.GetHeartbeat()
				log.Debug("Worker heartbeat", "running_jobs", hb.GetRunningJobs(), "kubernetes_answers", hb.GetKubernetesAnswers())
				// Answered now, so the exchange the worker measures its clock
				// with lasts one round trip.
				if !lost() && !heartbeat() {
					return endedFor(domain.DisconnectStoppedReading)
				}
			case m.GetRenew() != nil && !lost():
				if !s.renew(ctx, log, id, m.GetRenew(), queue) {
					return endedFor(domain.DisconnectStoppedReading)
				}
			case m.GetChecks() != nil && !lost():
				unwritten = m.GetChecks()
				if s.report(ctx, log, conn, unwritten) {
					unwritten = nil
				}
			case m.GetMaxJobSizes() != nil && !lost():
				untold = maxJobSizesFromProto(m.GetMaxJobSizes())
				if s.toldMaxJobSize(ctx, log, conn, *untold) {
					untold = nil
				}
			case m.GetProgress() != nil && !lost():
				if m.GetProgress().GetSnapshot() && !snap.done {
					snap.note(m.GetProgress().GetAttempt())
				}
				s.progress(ctx, log, id, m.GetProgress())
			case m.GetSnapshotDone() != nil && !lost():
				if snap.done {
					log.Warn("Worker sent the end of its snapshot twice; the second is ignored")
					break
				}
				snap.done = true
				if !s.snapshotDone(ctx, log, conn, snap) {
					return endedFor(domain.DisconnectError)
				}
				intents.ready, intents.due = true, true
			case m.GetExit() != nil && !lost():
				exits.store(ctx, m.GetExit(), func(e *workerv1.Exit) *workerv1.ToWorker { return s.exit(ctx, log, id, e) })
			case (m.GetProgress() != nil || m.GetExit() != nil || m.GetSnapshotDone() != nil) && lost():
				log.Debug("A connection that lost the worker's lease takes no report; the worker sends it again on its newer connection")
			default:
				log.Warn("Worker sent a message this protocol does not expect now", "message", fmt.Sprintf("%T", m.GetBody()))
			}
		case <-conn.Checks():
			if !lost() {
				log.Info("Asking the worker to run its checks again")
				if !queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_RunChecks{RunChecks: &workerv1.RunChecks{}}}) {
					return endedFor(domain.DisconnectStoppedReading)
				}
			}
		case r := <-conn.Reads():
			if !lost() && !queue(&workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_ReadLog{
				ReadLog: &workerv1.ReadLog{Request: r.Request, Attempt: r.Attempt.String(), Location: r.Location}}}) {
				return endedFor(domain.DisconnectStoppedReading)
			}
		case done := <-exits.done:
			exits.finished(done.attempt)
			if done.stored != nil && !lost() && !queue(done.stored) {
				return endedFor(domain.DisconnectStoppedReading)
			}
		case err := <-recvErr:
			if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
				log.Info("Worker connection closed")
			} else {
				log.Info("Worker connection closed", "error", err)
			}
			return closedBy(err)
		case <-ticker.C:
			intents.due = true
			if unwritten != nil && !lost() && s.report(ctx, log, conn, unwritten) {
				unwritten = nil
			}
			if untold != nil && !lost() && s.toldMaxJobSize(ctx, log, conn, *untold) {
				untold = nil
			}
			if !lost() && !heartbeat() {
				return endedFor(domain.DisconnectStoppedReading)
			}
		case err := <-sendErr:
			log.Info("Worker connection closed", "error", err)
			return closedBy(err)
		case <-silence.C:
			log.Warn("Worker missed its heartbeats; closing its connection", "silent_for", s.pacing.Silence)
			return endedFor(domain.DisconnectMissedHeartbeats)
		case loss := <-conn.Lost():
			if loss == domain.LossRemoved {
				log.Warn("Worker removed; closing its connection")
				return domain.DisconnectWorkerRemoved
			}
			log.Info("A newer connection took the worker's lease; watching this connection for a takeover", "watch", s.pacing.TakeoverWatch)
			watch = time.After(s.pacing.TakeoverWatch)
		case <-watch:
			if seen {
				// Two processes hold the worker's key: a takeover, counted as
				// such and as no disconnect.
				s.countTakeover(log, id)
				return domain.NoDisconnect
			}
			log.Info("Closing the worker connection: a newer connection holds the worker's lease")
			return domain.DisconnectReplaced
		case <-maxAge.C:
			if !lost() && leaving == nil && !sendLeave(model.WorkerLeaveReasonConnectionMaxAge) {
				return endedFor(domain.DisconnectStoppedReading)
			}
		case <-leave:
			// A stream watched for a takeover gets no Leave: the watch ends
			// it, and Shutdown waits for it.
			leave = nil
			if !lost() && leaving == nil && !sendLeave(model.WorkerLeaveReasonShutdown) {
				return endedFor(domain.DisconnectStoppedReading)
			}
		case <-leaving:
			log.Info("Closing the worker connection: the worker did not leave", "waited", s.pacing.LeaveGrace)
			return left
		case <-ctx.Done():
			log.Info("Worker connection closed")
			return closedBy(ctx.Err())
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

// report records the check results the worker reported on conn and reports
// whether they were stored; a failed write is logged.
func (s *Server) report(ctx context.Context, log *slog.Logger, conn *workerconn.Connection, c *workerv1.CheckResults) bool {
	r := checksFromProto(c)
	if err := s.sessions.Report(ctx, conn, r); err != nil {
		log.Error("Recording the worker's check results failed; writing them again at the next heartbeat interval", "error", err)
		return false
	}
	log.Info("Worker reported its checks", "ready", r.Ready, "failed_check", r.FailedCheck,
		"clock_offset_seconds", r.ClockOffset.Seconds, "clock_offset_known", r.ClockOffset.Known, "failed_checks", failedChecks(r))
	return true
}

// toldMaxJobSize stores and publishes the maximum Job size the worker told on
// conn and reports whether that is done; a failed write is logged.
func (s *Server) toldMaxJobSize(ctx context.Context, log *slog.Logger, conn *workerconn.Connection, most model.MaxJobSizes) bool {
	if s.maxJobSizes == nil {
		return true
	}
	if err := s.maxJobSizes.Told(ctx, conn.Lease, most); err != nil {
		log.Error("Storing the worker's maximum Job size failed; storing it again at the next heartbeat interval", "error", err)
		return false
	}
	log.Info("Worker told its maximum Job size", "memory", model.MemoryText(most.Default.MemoryBytes),
		"cpu", model.CPUText(most.Default.CPUMillicores), "projects_with_their_own", len(most.Projects))
	return true
}

// maxJobSizesFromProto reads the maximum Job size a worker told, nil when it
// told none. A project's name may hold a zero byte Postgres cannot store, so it
// has U+FFFD in place of it (pgtext).
func maxJobSizesFromProto(m *workerv1.MaxJobSizes) *model.MaxJobSizes {
	if m == nil {
		return nil
	}
	out := jobsizepb.FromProto(m)
	for name, most := range out.Projects {
		if clean := pgtext.Text(name); clean != name {
			delete(out.Projects, name)
			out.Projects[clean] = most
		}
	}
	return &out
}

// checksFromProto reads c: its clock offset is unknown when the worker has
// measured none, and a result's time is zero while its check has not run. A
// result that names no check of the worker_check vocabulary, and a second
// result of a check, are left out (OneResultPerCheck). A problem may
// quote what a container printed, with a zero byte Postgres cannot store, so it has
// U+FFFD in place of it (pgtext).
func checksFromProto(c *workerv1.CheckResults) domain.CheckReport {
	r := domain.CheckReport{Ready: c.GetReady(), FailedCheck: c.GetFailedCheck()}
	if c.GetClockOffset() != nil {
		r.ClockOffset = domain.ClockOffset{Seconds: c.GetClockOffset().AsDuration().Seconds(), Known: true}
	}
	var results []domain.CheckResult
	for _, res := range c.GetResults() {
		out := domain.CheckResult{Check: model.WorkerCheck(res.GetCheck()), Passed: res.GetPassed(), Problem: pgtext.Text(res.GetProblem()),
			Running: res.GetRunning(), Off: res.GetOff()}
		if res.GetCheckedAt() != nil {
			out.CheckedAt = res.GetCheckedAt().AsTime()
		}
		results = append(results, out)
	}
	r.Checks = domain.OneResultPerCheck(results)
	return r
}

// failedChecks names the checks of r whose last result failed; a check that
// is off never runs, so it never failed.
func failedChecks(r domain.CheckReport) []string {
	var out []string
	for _, c := range r.Checks {
		if !c.Passed && !c.Off {
			out = append(out, string(c.Check))
		}
	}
	return out
}

// countTakeover counts a takeover of the worker id names and logs the source
// addresses of both connections: this one (in log) and the newer one.
func (s *Server) countTakeover(log *slog.Logger, id domain.Identity) {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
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
		CheckReport:      checksFromProto(h.GetChecks()),
		MaxJobSizes:      maxJobSizesFromProto(h.GetMaxJobSizes()),
	}
}

// exits stores a control stream's exit records off its loop, one goroutine
// per record: storing a record runs a database transaction
// (workerreports.Service.Exit), which a busy database can hold up, and the
// loop keeps exchanging heartbeats and taking other reports meanwhile. A
// record sent again while its attempt's record is being stored is skipped:
// the one being stored answers it. Each goroutine hands its ExitStored answer,
// nil when the record was not stored, to the loop on done; once the stream's
// context ends it hands nothing, and the worker sends the record again on its
// next connection.
type exits struct {
	storing map[string]bool
	done    chan storedExit
}

// storedExit is the answer to the exit record of attempt, nil when it was
// not stored.
type storedExit struct {
	attempt string
	stored  *workerv1.ToWorker
}

func newExits() *exits {
	return &exits{storing: map[string]bool{}, done: make(chan storedExit)}
}

// finished notes that the record of attempt is no longer being stored, so
// the record sent again is stored.
func (x *exits) finished(attempt string) { delete(x.storing, attempt) }

// store stores e with storeFn in a goroutine of its own, unless the record of
// e's attempt is being stored.
func (x *exits) store(ctx context.Context, e *workerv1.Exit, storeFn func(*workerv1.Exit) *workerv1.ToWorker) {
	attempt := e.GetAttempt()
	if x.storing[attempt] {
		return
	}
	x.storing[attempt] = true
	go func() {
		answer := storedExit{attempt: attempt, stored: storeFn(e)}
		select {
		case x.done <- answer:
		case <-ctx.Done():
		}
	}()
}
