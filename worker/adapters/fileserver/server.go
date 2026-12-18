// Package fileserver is the worker's file port: the stage-in step of a Job
// reads each input with GET /files/<link>, and the stage-out step hands each
// output over with PUT /files/<link>, where <link> is the token of the link
// the worker made for that Job, file and direction. It reads the caller's
// address from the connection and leaves every decision to the files
// service: which pod may use a link, where a file comes from and goes. A
// transfer that breaks halfway breaks the response off, so a pod never takes
// half a file for the whole of it.
package fileserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Handler serves the file port's two calls.
func Handler(svc ports.JobFiles, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+filelink.Path+"{token}", func(w http.ResponseWriter, r *http.Request) {
		body, err := svc.OpenInput(r.Context(), r.PathValue("token"), peerOf(r))
		if err != nil {
			fail(w, logger, r, err)
			return
		}
		defer func() { _ = body.Close() }()
		w.Header().Set("Content-Type", "application/octet-stream")
		if _, err := io.Copy(w, body); err != nil {
			logger.Warn("Sending a file to a pod failed; its response is broken off", "from", r.RemoteAddr, "error", err)
			// Breaking the response off tells the pod the transfer failed: a
			// response that ended cleanly would read as the whole file.
			panic(http.ErrAbortHandler)
		}
	})
	mux.HandleFunc("PUT "+filelink.Path+"{token}", func(w http.ResponseWriter, r *http.Request) {
		if err := svc.ReceiveOutput(r.Context(), r.PathValue("token"), peerOf(r), r.Body); err != nil {
			fail(w, logger, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

// peerOf is the IP address the request came from.
func peerOf(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// fail answers err: 403 for a link the caller may not use, 404 for an input
// no file is stored for, 413 for an output over the limit or an input too
// large to check against its stamp, 422 for an input that does not match its
// stamp, and 503 for a transfer that may pass when tried again.
func fail(w http.ResponseWriter, logger *slog.Logger, r *http.Request, err error) {
	code := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, filelink.ErrRefused), errors.Is(err, filelink.ErrExpired):
		code = http.StatusForbidden
	case errors.Is(err, ports.ErrFileAbsent):
		code = http.StatusNotFound
	case errors.Is(err, ports.ErrTooLarge):
		code = http.StatusRequestEntityTooLarge
	case errors.Is(err, ports.ErrStampMismatch):
		code = http.StatusUnprocessableEntity
	}
	if code != http.StatusNotFound {
		logger.Warn("A file request was not served", "method", r.Method, "from", r.RemoteAddr, "status", code, "error", err)
	}
	http.Error(w, err.Error(), code)
}

// Server is the file port's HTTP server.
type Server struct {
	httpServer *http.Server
	listener   net.Listener
	logger     *slog.Logger
}

// NewServer returns the server of the file port on port. It serves the file
// service Start is given.
func NewServer(port string, logger *slog.Logger) *Server {
	return &Server{logger: logger, httpServer: &http.Server{
		Addr: ":" + port, ReadHeaderTimeout: 10 * time.Second,
	}}
}

// Listen binds the file port. main calls it before its first outgoing
// connection, so none of the worker's own connections can hold the port, and
// a taken port stops the worker at startup.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("listen on file port %s: %w", s.httpServer.Addr, err)
	}
	s.listener = ln
	return nil
}

// Start serves svc on the port Listen bound until Shutdown, then returns nil.
func (s *Server) Start(svc ports.JobFiles) error {
	s.httpServer.Handler = Handler(svc, s.logger)
	s.logger.Info("Starting the file port", "addr", s.listener.Addr().String())
	if err := s.httpServer.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Shutdown stops the file port once the transfers under way ended, or ctx
// did.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("Shutting down the file port")
	return s.httpServer.Shutdown(ctx)
}
