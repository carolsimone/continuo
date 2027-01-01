package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	releasev1 "github.com/carolsimone/continuo/release-controller/api/release/v1"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// Server serves release-controller's gRPC API: release.v1.ReleaseQuery, the
// read-only view of a candidate release, and release.v1.FailedLogErasure, which
// erases failure text from the release checks (failed_log_erasure.go). Start
// blocks serving the listener and Shutdown stops it gracefully, so a caller can
// run Start in one goroutine and Shutdown from a shutdown handler.
type Server struct {
	releasev1.UnimplementedReleaseQueryServer
	grpcServer *grpc.Server
	listener   net.Listener
	logger     *slog.Logger
	newUoW     func() uow.UnitOfWork
}

// NewServer returns a server ready to Start on lis, which main bound before its
// first outgoing connection. Each ReleaseQuery call reads through a unit of
// work of its own from deps.NewUoW, which is never begun: the read uses the
// connection pool directly. Each FailedLogErasure call runs the failed-log
// erasure handlers over deps.
func NewServer(lis net.Listener, deps *handlers.Deps, logger *slog.Logger) *Server {
	// The identity interceptor runs first so the caller's user id is on the
	// context before the logging interceptor or any handler reads it.
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(identity.UnaryServerInterceptor(), loggingInterceptor(logger)),
	)
	s := &Server{grpcServer: grpcServer, listener: lis, logger: logger, newUoW: deps.NewUoW}
	releasev1.RegisterReleaseQueryServer(grpcServer, s)
	releasev1.RegisterFailedLogErasureServer(grpcServer, &failedLogErasure{deps: deps})
	reflection.Register(grpcServer)
	return s
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string { return s.listener.Addr().String() }

// Start serves requests until Shutdown is called, then returns nil. Called
// after Shutdown, it returns an error wrapping grpc.ErrServerStopped.
func (s *Server) Start() error {
	s.logger.Info("Starting gRPC server", "addr", s.Addr())
	if err := s.grpcServer.Serve(s.listener); err != nil {
		return fmt.Errorf("failed to serve: %w", err)
	}
	return nil
}

// Shutdown stops accepting calls and waits for in-flight ones to finish, or
// stops them when ctx ends first.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down gRPC server")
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

// GetReleaseNotices returns the notices of a candidate release.
func (s *Server) GetReleaseNotices(ctx context.Context, req *releasev1.GetReleaseNoticesRequest) (*releasev1.GetReleaseNoticesResponse, error) {
	rel, err := s.candidate(ctx, req.GetReleaseId())
	if err != nil {
		return nil, err
	}
	return &releasev1.GetReleaseNoticesResponse{
		ReleaseId: rel.ID(),
		Status:    string(rel.Status()),
		Notices:   noticesToProto(serialization.NoticesFromDomain(rel.Notices())),
	}, nil
}

// GetReleaseWarnings returns the release check warnings of a candidate release.
func (s *Server) GetReleaseWarnings(ctx context.Context, req *releasev1.GetReleaseWarningsRequest) (*releasev1.GetReleaseWarningsResponse, error) {
	rel, err := s.candidate(ctx, req.GetReleaseId())
	if err != nil {
		return nil, err
	}
	warnings := make([]*releasev1.ReleaseWarning, 0, len(rel.Warnings()))
	for _, w := range rel.Warnings() {
		warnings = append(warnings, &releasev1.ReleaseWarning{NodeId: w.NodeID, Message: w.Message})
	}
	return &releasev1.GetReleaseWarningsResponse{
		ReleaseId: rel.ID(),
		Status:    string(rel.Status()),
		Warnings:  warnings,
	}, nil
}

// candidate reads the candidate release a call names, or returns the gRPC status its
// caller answers with: INVALID_ARGUMENT for an empty id, INTERNAL for a failed read and
// NOT_FOUND for an unknown id. A fix's release check id is unknown here, as it is to
// GET /releases/{id}.
func (s *Server) candidate(ctx context.Context, id string) (*releasecheck.Check, error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "release_id is required")
	}
	rel, err := s.newUoW().ReleaseCheckRepo().Get(ctx, id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read release %q: %v", id, err)
	}
	if rel == nil || rel.Kind() != releasecheck.KindCandidate {
		return nil, status.Errorf(codes.NotFound, "release %q not found", id)
	}
	return rel, nil
}

// noticesToProto maps the notices' wire DTOs, which already carry the wire
// rules (the run operation spelled out, no nil list), onto the proto messages.
func noticesToProto(in []serialization.NoticeDTO) []*releasev1.ReleaseNotice {
	out := make([]*releasev1.ReleaseNotice, 0, len(in))
	for _, n := range in {
		rebuilds := make([]*releasev1.Rebuild, 0, len(n.Rebuilds))
		for _, r := range n.Rebuilds {
			rebuilds = append(rebuilds, &releasev1.Rebuild{NodeId: r.NodeID, Materialized: r.Materialized, Operation: r.Operation, Schedule: r.Schedule})
		}
		refresh := make([]*releasev1.ScheduledRefresh, 0, len(n.RefreshOnSchedule))
		for _, b := range n.RefreshOnSchedule {
			refresh = append(refresh, &releasev1.ScheduledRefresh{NodeId: b.NodeID, Materialized: b.Materialized, Schedule: b.Schedule})
		}
		outside := make([]*releasev1.OutsideObject, 0, len(n.Warehouse.OutsideContinuo))
		for _, o := range n.Warehouse.OutsideContinuo {
			outside = append(outside, &releasev1.OutsideObject{Object: o.Object, Kind: o.Kind, Owner: o.Owner})
		}
		out = append(out, &releasev1.ReleaseNotice{
			Kind:              n.Kind,
			NodeId:            n.NodeID,
			Project:           n.Project,
			EngineFamily:      n.EngineFamily,
			Change:            n.Change,
			Columns:           &releasev1.ColumnChanges{Added: n.Columns.Added, Removed: n.Columns.Removed, Retyped: n.Columns.Retyped},
			Load:              &releasev1.SeedLoad{Operation: n.Load.Operation, DropsTable: n.Load.DropsTable, Reason: n.Load.Reason},
			Rebuilds:          rebuilds,
			RefreshOnSchedule: refresh,
			Warehouse: &releasev1.WarehouseFindings{
				Checked: n.Warehouse.Checked, Completeness: n.Warehouse.Completeness, OutsideContinuo: outside,
			},
			Prediction:  n.Prediction,
			StopReason:  n.StopReason,
			Unvalidated: n.Unvalidated,
		})
	}
	return out
}

// loggingInterceptor logs every unary call; a failed call is logged at error
// level only when the failure is the server's, not the caller's.
func loggingInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		logger.Info("gRPC request", "method", info.FullMethod)
		resp, err := handler(ctx, req)
		if err != nil {
			level := slog.LevelWarn
			if status.Code(err) == codes.Internal || status.Code(err) == codes.Unknown {
				level = slog.LevelError
			}
			logger.Log(ctx, level, "gRPC error", "method", info.FullMethod, "error", err)
		}
		return resp, err
	}
}
