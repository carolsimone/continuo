// Package internalgrpc serves execution-controller's internal port: the
// gRPC server the ui reads (execution.v1.WorkerQuery, and
// execution.v1.StoredFileQuery for the files continuo stores) and an admin's
// `continuo erase` calls (execution.v1.FailedLogErasure), plain-text inside
// the cluster, which no worker reaches. Every instance answers the same,
// since each reads the database. Each unary call carries the caller's
// identity and tenant (pkg/identity's interceptor).
package internalgrpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/failedlogerasure"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The internal port's limits: the largest message either side may send, how
// often an idle connection is pinged and how long a ping may go unanswered,
// and how often a client may ping.
const (
	maxMessageBytes  = 4 << 20
	keepaliveTime    = 2 * time.Minute
	keepaliveTimeout = 20 * time.Second
	keepaliveMinTime = 30 * time.Second
)

// Server serves the internal port. Start blocks serving the listener and
// Shutdown stops it, so a caller can run Start in one goroutine and Shutdown
// from a shutdown handler.
type Server struct {
	executionv1.UnimplementedWorkerQueryServer
	executionv1.UnimplementedFailedLogErasureServer
	executionv1.UnimplementedStoredFileQueryServer
	grpcServer       *grpc.Server
	listener         net.Listener
	workers          repository.WorkerStatusReader
	output           *liveoutput.Service
	reads            *logreads.Service
	checks           ports.WorkerCheckRequests
	failedLogErasure *failedlogerasure.Service
	files            ports.FileStore
	logger           *slog.Logger
	// stopping ends once Shutdown starts, and with it every watch the port
	// serves, so a shutdown does not wait for watches to end on their own.
	stopping context.Context
	stop     context.CancelFunc
}

// Option changes how NewServer builds a Server.
type Option func(*Server)

// WithLiveOutput makes the port serve watches of the attempts' live output
// (WatchOutput) through live. Without it WatchOutput is UNIMPLEMENTED.
func WithLiveOutput(live *liveoutput.Service) Option {
	return func(s *Server) { s.output = live }
}

// WithLogReads makes the port serve reads of attempts' full logs from the
// customer's bucket (ReadLog) through reads. Without it ReadLog is
// UNIMPLEMENTED.
func WithLogReads(reads *logreads.Service) Option {
	return func(s *Server) { s.reads = reads }
}

// WithCheckRequests makes the port serve a person's requests that a worker
// run its checks again (RunWorkerChecks) through requests. Without it
// RunWorkerChecks is UNIMPLEMENTED.
func WithCheckRequests(requests ports.WorkerCheckRequests) Option {
	return func(s *Server) { s.checks = requests }
}

// WithFailedLogErasure makes the port serve failed-log erasure
// (FailedLogErasure) through svc. Without it every failed-log erasure call is
// UNIMPLEMENTED.
func WithFailedLogErasure(svc *failedlogerasure.Service) Option {
	return func(s *Server) { s.failedLogErasure = svc }
}

// NewServer listens on the TCP address addr (":50058"; port 0 picks a free
// one) and returns a server ready to Start that reads the workers through
// workers.
func NewServer(addr string, workers repository.WorkerStatusReader, logger *slog.Logger, opts ...Option) (*Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on the internal port: %w", err)
	}
	s := &Server{listener: lis, workers: workers, logger: logger}
	s.stopping, s.stop = context.WithCancel(context.Background())
	for _, o := range opts {
		o(s)
	}
	s.grpcServer = grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: keepaliveTime, Timeout: keepaliveTimeout}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: keepaliveMinTime, PermitWithoutStream: true}),
		grpc.ChainUnaryInterceptor(identity.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(identity.StreamServerInterceptor()),
	)
	executionv1.RegisterWorkerQueryServer(s.grpcServer, s)
	executionv1.RegisterFailedLogErasureServer(s.grpcServer, s)
	executionv1.RegisterStoredFileQueryServer(s.grpcServer, s)
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string { return s.listener.Addr().String() }

// Start serves the internal port until Shutdown is called, then returns nil.
func (s *Server) Start() error {
	s.logger.Info("Starting the internal port", "addr", s.Addr())
	if err := s.grpcServer.Serve(s.listener); err != nil {
		return fmt.Errorf("serve the internal port: %w", err)
	}
	return nil
}

// Shutdown ends every watch, stops taking calls and waits for the calls in
// flight, until ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down the internal port")
	s.stop()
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

// ListWorkers answers every worker's connection, ordered by tenant and
// worker. A failed read is UNAVAILABLE.
func (s *Server) ListWorkers(ctx context.Context, _ *executionv1.ListWorkersRequest) (*executionv1.ListWorkersResponse, error) {
	statuses, at, err := s.workers.Statuses(ctx)
	if err != nil {
		s.logger.Error("Reading the workers' connections failed", "error", err)
		return nil, status.Error(codes.Unavailable, "execution-controller could not read the workers' connections")
	}
	resp := &executionv1.ListWorkersResponse{ReadAt: timestamppb.New(at), Workers: make([]*executionv1.Worker, 0, len(statuses))}
	for _, w := range statuses {
		resp.Workers = append(resp.Workers, &executionv1.Worker{
			TenantId: w.TenantID, WorkerId: w.WorkerID, Connected: w.Connected,
			ConnectedSince: timestampOrNil(w.ConnectedSince), DisconnectedSince: timestampOrNil(w.DisconnectedSince),
			FromAddress: w.FromAddress, Version: w.Version,
			ClockOffsetSeconds: w.ClockOffset.Seconds, ClockOffsetKnown: w.ClockOffset.Known,
			HeldByInstance: w.Instance, Ready: w.Ready, FailedCheck: w.FailedCheck, Takeovers: w.Takeovers,
			RenewedAt: timestampOrNil(w.RenewedAt), Checks: checksToProto(w.Checks),
		})
	}
	return resp, nil
}

// checksToProto is a worker's check results as the internal port carries
// them: a time unset while its check has not run, and a check that is off
// marked off.
func checksToProto(results []workerconn.CheckResult) []*executionv1.WorkerCheck {
	out := make([]*executionv1.WorkerCheck, 0, len(results))
	for _, r := range results {
		out = append(out, &executionv1.WorkerCheck{Check: string(r.Check), Passed: r.Passed, Problem: r.Problem,
			CheckedAt: timestampOrNil(r.CheckedAt), Running: r.Running, Off: r.Off})
	}
	return out
}

// RunWorkerChecks records a person's request that the worker run its checks
// again; the instance that holds the worker's lease sends it RunChecks.
func (s *Server) RunWorkerChecks(ctx context.Context, req *executionv1.RunWorkerChecksRequest) (*executionv1.RunWorkerChecksResponse, error) {
	if s.checks == nil {
		return nil, status.Error(codes.Unimplemented, "this execution-controller takes no check requests")
	}
	if req.GetTenantId() == "" || req.GetWorkerId() == "" {
		return nil, status.Error(codes.InvalidArgument, "a check request names a tenant and a worker")
	}
	id := workerconn.Identity{TenantID: req.GetTenantId(), WorkerID: req.GetWorkerId()}
	if err := s.checks.Request(ctx, id); err != nil {
		if errors.Is(err, ports.ErrWorkerUnknown) {
			return nil, status.Errorf(codes.NotFound, "no worker %s of tenant %s", id.WorkerID, id.TenantID)
		}
		s.logger.Error("Recording a request that a worker run its checks again failed", "tenant", id.TenantID, "worker", id.WorkerID, "error", err)
		return nil, status.Error(codes.Unavailable, "execution-controller could not record the request")
	}
	s.logger.Info("A person asked a worker to run its checks again", "tenant", id.TenantID, "worker", id.WorkerID)
	return &executionv1.RunWorkerChecksResponse{}, nil
}

// timestampOrNil is t as a protobuf timestamp, unset for the zero time.
func timestampOrNil(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}
