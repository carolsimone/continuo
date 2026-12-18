package http

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/carolsimone/continuo/pkg/liveness"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
)

// Server is the HTTP server for the release-controller. It exposes a REST API
// for CI to submit release candidates and for operators to inspect release state.
type Server struct {
	deps     *handlers.Deps
	registry *liveness.Registry
	port     string
	mux      *http.ServeMux
	srv      *http.Server
	listener net.Listener
	log      *slog.Logger
}

// NewServer creates a Server that serves only its health routes. Call Listen to
// bind the port, Start to serve and ServeAPI to add the API once its dependencies exist, so
// the process answers its probes while it waits for them. Health is backed by
// registry across two paths with different semantics: /healthz (readiness)
// reflects workers + heartbeats + dependency probes, /livez (liveness) reflects
// workers + heartbeats ONLY. Deploy config points the Kubernetes readinessProbe
// at /healthz and the livenessProbe at /livez (see
// deploy/continuo/values.yaml), so a dependency outage pulls the pod from
// Service endpoints without restarting it, while a dead/wedged consumer both
// fails readiness AND restarts the pod.
func NewServer(registry *liveness.Registry, port string, log *slog.Logger) *Server {
	s := &Server{registry: registry, port: port, mux: http.NewServeMux(), log: log}
	s.mux.HandleFunc("GET /healthz", liveness.Handler("readiness", s.registry.Check, s.log))
	s.mux.HandleFunc("GET /livez", liveness.Handler("liveness", s.registry.LivenessCheck, s.log))
	return s
}

// ServeAPI adds the API routes, served from deps. Call it once. It is safe to call
// while the server is listening: until it returns an API path answers 404, and the
// startup gate keeps the pod out of its Service for that time.
func (s *Server) ServeAPI(deps *handlers.Deps) {
	s.deps = deps
	s.mux.HandleFunc("POST /releases", s.handleReceiveCandidate)
	s.mux.HandleFunc("GET /releases/{id}", s.handleGetRelease)
	s.mux.HandleFunc("POST /releases/{id}/retry-remediation", s.handleRetryRemediation)
	s.mux.HandleFunc("GET /releases", s.handleListReleases)
	s.mux.HandleFunc("GET /live-release", s.handleGetLiveRelease)
	s.mux.HandleFunc("POST /release-checks", s.handleReceiveFix)
	s.mux.HandleFunc("GET /release-checks/{id}", s.handleGetReleaseCheck)
	s.mux.HandleFunc("GET /release-checks", s.handleListReleaseChecks)
	s.mux.HandleFunc("GET /release-queue", s.handleGetReleaseQueue)
}

// Routes returns the handler tree: the health routes, plus the API routes once
// ServeAPI has added them.
func (s *Server) Routes() http.Handler { return s.mux }

// Listen binds the HTTP port. main calls it before its first outgoing
// connection, so none of the component's own connections can hold the port,
// and a taken port stops the component at startup.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", ":"+s.port) //nolint:gosec // G102: the kubelet, CI and ui reach the HTTP API at the pod's address, so it listens on every interface
	if err != nil {
		return fmt.Errorf("listen on HTTP port %s: %w", s.port, err)
	}
	s.listener = ln
	return nil
}

// Start serves on the port Listen bound and blocks until ctx is cancelled, at
// which point it performs a graceful 5-second shutdown.
func (s *Server) Start(ctx context.Context) error {
	s.srv = &http.Server{Handler: s.Routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() { //nolint:gosec // G118: ctx is already Done() by the time we get here, so it cannot supply a working deadline for Shutdown; a fresh context.Background() is required, not a request-scoped one
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(shutdownCtx)
	}()
	s.log.Info("release-controller HTTP listening", "port", s.port)
	if err := s.srv.Serve(s.listener); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
