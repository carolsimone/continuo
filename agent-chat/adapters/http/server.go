package http

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/carolsimone/continuo/pkg/liveness"
)

// Server wraps the HTTP server exposing a process-up probe (/health),
// readiness (/ready), and liveness (/livez) endpoints.
type Server struct {
	listener   net.Listener
	httpServer *http.Server
	logger     *slog.Logger
}

// NewServer creates a new HTTP health server. Readiness and liveness are
// answered from the supplied liveness registry; /health returns 200 as long
// as the process can serve HTTP. agent-chat runs no stream consumers, so
// /ready additionally checks a Postgres dependency probe, while /livez has no
// workers or heartbeats registered and is a constant 200 — the route exists
// so the deploy chart's two probes stay uniform across components.
func NewServer(port int, registry *liveness.Registry, logger *slog.Logger) *Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/ready", newReadinessHandler(registry))
	mux.HandleFunc("/livez", newLivenessHandler(registry))

	return &Server{
		httpServer: &http.Server{
			Addr:              fmt.Sprintf(":%d", port),
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
		logger: logger,
	}
}

// Listen binds the health port. main calls it before its first outgoing
// connection, so none of the component's own connections can hold the port,
// and a taken port stops the component at startup.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("listen on health port %s: %w", s.httpServer.Addr, err)
	}
	s.listener = ln
	return nil
}

// Start serves on the port Listen bound until Shutdown, then returns nil.
func (s *Server) Start() error {
	s.logger.Info("Starting HTTP health server", "addr", s.listener.Addr().String())
	if err := s.httpServer.Serve(s.listener); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// Shutdown gracefully shuts down the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down HTTP health server")
	return s.httpServer.Shutdown(ctx)
}

// healthResponse is the JSON body for /health.
type healthResponse struct {
	Status    string `json:"status"`
	Component string `json:"component"`
}

// readinessResponse is the JSON body for /ready and /livez.
type readinessResponse struct {
	Status    string   `json:"status"`
	Component string   `json:"component"`
	Unhealthy []string `json:"unhealthy,omitempty"`
}

// healthHandler handles the process-up check. It returns 200 as long as the
// process is running and able to serve HTTP.
func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(healthResponse{Status: "healthy", Component: "agent-chat"}) //nolint:errcheck
}

// newReadinessHandler returns a readiness handler backed by the liveness
// registry. It responds 503 when any registered worker has exited with an
// error or any cached dependency probe fails, so Kubernetes stops routing
// traffic to an unhealthy pod.
func newReadinessHandler(registry *liveness.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		failures := registry.Check(r.Context())
		if len(failures) == 0 {
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(readinessResponse{Status: "ready", Component: "agent-chat"}) //nolint:errcheck
			return
		}
		names := make([]string, 0, len(failures))
		for _, f := range failures {
			names = append(names, f.Name)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(readinessResponse{Status: "not_ready", Component: "agent-chat", Unhealthy: names}) //nolint:errcheck
	}
}

// newLivenessHandler returns a liveness handler backed by the liveness
// registry. It responds 503 only when a registered worker has exited with an
// error or a worker heartbeat has gone stale — never for a dependency-probe
// failure, since a dependency outage must stop traffic (readiness) rather
// than restart a pod whose workers are already retrying through it. Reuses
// readinessResponse: the payload shape (status/component/unhealthy) is shared
// with /ready, only the status values and the source check differ.
func newLivenessHandler(registry *liveness.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		failures := registry.LivenessCheck(r.Context())
		if len(failures) == 0 {
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(readinessResponse{Status: "live", Component: "agent-chat"}) //nolint:errcheck
			return
		}
		names := make([]string, 0, len(failures))
		for _, f := range failures {
			names = append(names, f.Name)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(readinessResponse{Status: "not_live", Component: "agent-chat", Unhealthy: names}) //nolint:errcheck
	}
}
