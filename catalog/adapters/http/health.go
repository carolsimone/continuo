package http

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/carolsimone/continuo/pkg/liveness"
	"github.com/carolsimone/continuo/pkg/portbind"
)

// HealthServer provides HTTP liveness and readiness endpoints with
// deliberately different semantics, both backed by the liveness registry:
//
//   - /ready (readiness) returns 503 when any registered worker has exited
//     with an error, any consumer's read-loop heartbeat has gone stale, OR any
//     external dependency probe (Redis/Neo4j) fails. A dependency outage
//     pulls the pod out of Service endpoints so no traffic is routed to it.
//   - /livez (liveness) returns 503 ONLY for worker/heartbeat failures — never
//     for a dependency outage. Restarting a pod whose backing store is briefly
//     down just turns a recoverable outage into CrashLoopBackOff; the
//     consumers are already retrying through it. A dead/wedged consumer
//     goroutine, though, SHOULD restart the pod, and does.
//   - /health is a plain process-up probe (always 200); retained for manual
//     use.
type HealthServer struct {
	listener net.Listener
	server   *http.Server
	logger   *slog.Logger
	registry *liveness.Registry
}

// NewHealthServer creates a new health check HTTP server reading readiness from
// the supplied liveness registry.
func NewHealthServer(port int, registry *liveness.Registry, logger *slog.Logger) *HealthServer {
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("OK")); err != nil {
			logger.Warn("Failed to write health response", "error", err)
		}
	})

	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		failures := registry.Check(r.Context())
		if len(failures) == 0 {
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write([]byte("READY")); err != nil {
				logger.Warn("Failed to write readiness response", "error", err)
			}
			return
		}
		for _, f := range failures {
			logger.Warn("Readiness check failed", "check", f.Name, "error", f.Err)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		if _, err := fmt.Fprintf(w, "NOT READY: %d check(s) unhealthy", len(failures)); err != nil {
			logger.Warn("Failed to write readiness response", "error", err)
		}
	})

	mux.HandleFunc("/livez", liveness.Handler("liveness", registry.LivenessCheck, logger))

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	return &HealthServer{
		server:   server,
		logger:   logger,
		registry: registry,
	}
}

// Listen binds the health port. main calls it before its first outgoing
// connection, so none of the component's own connections can hold the port,
// and a taken port stops the component at startup.
func (h *HealthServer) Listen() error {
	ln, err := portbind.ListenAddr(h.server.Addr, "health")
	if err != nil {
		return err
	}
	h.listener = ln
	return nil
}

// Start serves on the port Listen bound until Shutdown, then returns nil.
func (h *HealthServer) Start() error {
	h.logger.Info("Starting health check server", "addr", h.listener.Addr().String())
	if err := h.server.Serve(h.listener); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("failed to serve health server: %w", err)
	}
	return nil
}

// Shutdown gracefully shuts down the HTTP server
func (h *HealthServer) Shutdown(ctx context.Context) error {
	h.logger.Info("Shutting down health check server")
	return h.server.Shutdown(ctx)
}
