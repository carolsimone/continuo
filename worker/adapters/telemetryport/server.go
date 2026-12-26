package telemetryport

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/carolsimone/continuo/pkg/portbind"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Server is the telemetry port's HTTP server.
type Server struct {
	httpServer *http.Server
	listener   net.Listener
	logger     *slog.Logger
}

// NewServer returns the server of the telemetry port on port. It serves the
// service Start is given. Its limits fit what a telemetry process sends: a small
// request every second on one connection.
func NewServer(port string, logger *slog.Logger) *Server {
	return &Server{logger: logger, httpServer: &http.Server{
		Addr: ":" + port, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}}
}

// Listen binds the telemetry port. main calls it before its first outgoing
// connection, so none of the worker's own connections can hold the port, and
// a taken port stops the worker at startup.
func (s *Server) Listen() error {
	ln, err := portbind.ListenAddr(s.httpServer.Addr, "telemetry")
	if err != nil {
		return err
	}
	s.listener = ln
	return nil
}

// Start serves svc on the port Listen bound until Shutdown, then returns nil.
func (s *Server) Start(svc ports.NodeTelemetry) error {
	s.httpServer.Handler = Handler(svc, s.logger)
	s.logger.Info("Starting the telemetry port", "addr", s.listener.Addr().String())
	if err := s.httpServer.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Shutdown stops the telemetry port once the requests under way ended, or ctx
// did.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down the telemetry port")
	return s.httpServer.Shutdown(ctx)
}
