// Package main is the receiver of OpenTelemetry spans of the e2e tests: the place a
// tenant would name in worker.nodeTelemetryExport.endpoint. It listens on :9300, takes
// what a worker sends, and gives it back to a test.
//
// Endpoints served:
//
//	POST /v1/traces
//	    Takes a request of the OpenTelemetry protocol over HTTP and keeps its headers
//	    and its body as they came, unread. Answers 200 with an empty body, which says
//	    that every span was taken.
//
//	GET  /received?contains={text}
//	    Returns the requests kept whose body holds text, oldest first, as a JSON list of
//	    {"header": {name: [value]}, "body": <base64>}. A protobuf body holds each of its
//	    texts as plain bytes, so a run's id finds the requests with that run's spans.
//	    The list is empty when there is none.
//
//	GET  /health
//	    Returns 200.
package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"
)

const (
	// requestsKept is how many requests the stub keeps, the newest ones. A worker sends
	// about one for each attempt, and the whole suite runs some hundreds.
	requestsKept = 2000
	// maxBody is the largest body the stub takes.
	maxBody = 16 << 20
)

// received is one request a worker sent.
type received struct {
	Header http.Header `json:"header"`
	Body   []byte      `json:"body"`
}

// handler returns the stub, which keeps the last limit requests.
func handler(limit int) http.Handler {
	var mu sync.Mutex
	kept := []received{}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		kept = append(kept, received{Header: r.Header.Clone(), Body: body})
		kept = kept[max(0, len(kept)-limit):]
		mu.Unlock()
		slog.Info("took spans", "bytes", len(body), "from", r.RemoteAddr)
		w.Header().Set("Content-Type", "application/x-protobuf")
	})
	mux.HandleFunc("GET /received", func(w http.ResponseWriter, r *http.Request) {
		text := []byte(r.URL.Query().Get("contains"))
		found := []received{}
		mu.Lock()
		for _, one := range kept {
			if bytes.Contains(one.Body, text) {
				found = append(found, one)
			}
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(found); err != nil {
			slog.Error("answer /received", "error", err)
		}
	})
	mux.HandleFunc("GET /health", func(http.ResponseWriter, *http.Request) {})
	return mux
}

func main() {
	srv := &http.Server{Addr: ":9300", Handler: handler(requestsKept), ReadHeaderTimeout: 10 * time.Second}
	slog.Info("stub-otlp: listening on :9300")
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("stub-otlp", "error", err)
		os.Exit(1)
	}
}
