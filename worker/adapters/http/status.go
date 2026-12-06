package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// Status hears the connector and serves what it heard on /status: whether
// the worker holds a connection execution-controller welcomed, the forward
// proxy it dials through, and the problem that keeps it from connecting.
type Status struct {
	proxy string

	mu      sync.Mutex
	open    bool
	problem string
}

var _ ports.Observer = (*Status)(nil)

// NewStatus returns the Status of a worker that dials through proxy
// (host:port), empty when it dials directly.
func NewStatus(proxy string) *Status { return &Status{proxy: proxy} }

// StatusResponse is the body of /status. Connection is "open" while the worker
// holds a connection execution-controller welcomed and "closed" otherwise;
// Proxy is the forward proxy the worker dials through, absent when none; and
// Problem says what keeps the worker from connecting, absent when nothing
// known does.
type StatusResponse struct {
	Component  string `json:"component"`
	Connection string `json:"connection"`
	Proxy      string `json:"proxy,omitempty"`
	Problem    string `json:"problem,omitempty"`
}

// Connection is no part of the status: how each connection ended shows in
// the worker's metrics.
func (s *Status) Connection(ports.ConnectionResult) {}

// ConnectionOpen records whether a welcomed connection is open.
func (s *Status) ConnectionOpen(open bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open = open
}

// IntentTaken is no part of the status.
func (s *Status) IntentTaken() {}

// ClockOffset is no part of the status.
func (s *Status) ClockOffset(time.Duration) {}

// Problem records what keeps the worker from connecting; empty clears it.
func (s *Status) Problem(problem string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.problem = problem
}

func (s *Status) response() StatusResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := StatusResponse{Component: "worker", Connection: "closed", Proxy: s.proxy, Problem: s.problem}
	if s.open {
		r.Connection = "open"
	}
	return r
}

// ServeHTTP answers /status with 200 and the StatusResponse.
func (s *Status) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(s.response()); err != nil {
		slog.Error("StatusHandler: failed to encode response", "error", err)
	}
}
