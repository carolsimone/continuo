package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// start serves a stub that keeps the last limit requests, and returns its address.
func start(t *testing.T, limit int) string {
	t.Helper()
	srv := httptest.NewServer(handler(limit))
	t.Cleanup(srv.Close)
	return srv.URL
}

// send posts body to path as the worker does, and returns the answer's status.
func send(t *testing.T, base, path, body string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Api-Key", "abc")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode
}

// receivedWith asks for the requests whose body holds text.
func receivedWith(t *testing.T, base, text string) []received {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/received?contains="+url.QueryEscape(text), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /received: %s: %s", resp.Status, answer)
	}
	var got []received
	if err := json.Unmarshal(answer, &got); err != nil {
		t.Fatalf("%s: %v", answer, err)
	}
	return got
}

// A request comes back as it was sent: its headers, and every byte of its body.
func TestARequestComesBackAsItWasSent(t *testing.T) {
	base := start(t, 10)
	body := "\x0a\x03\x00\xffrun-1"
	if status := send(t, base, "/v1/traces", body); status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	send(t, base, "/v1/traces", "run-2")

	got := receivedWith(t, base, "run-1")
	if len(got) != 1 {
		t.Fatalf("%d requests hold run-1, want 1", len(got))
	}
	if string(got[0].Body) != body {
		t.Errorf("body %q, want %q", got[0].Body, body)
	}
	if key := got[0].Header.Get("X-Api-Key"); key != "abc" {
		t.Errorf("header X-Api-Key %q, want abc", key)
	}
	if kind := got[0].Header.Get("Content-Type"); kind != "application/x-protobuf" {
		t.Errorf("content type %q", kind)
	}
}

// No request with the text is an empty list, which a test reads as "not yet".
func TestNoRequestIsAnEmptyList(t *testing.T) {
	if got := receivedWith(t, start(t, 10), "run-1"); got == nil || len(got) != 0 {
		t.Errorf("got %v, want an empty list", got)
	}
}

// The stub keeps the newest requests, so a long suite does not fill its memory.
func TestOnlyTheNewestRequestsAreKept(t *testing.T) {
	base := start(t, 2)
	for i := range 3 {
		send(t, base, "/v1/traces", fmt.Sprintf("run-%d", i))
	}
	got := receivedWith(t, base, "run-")
	if len(got) != 2 || string(got[0].Body) != "run-1" || string(got[1].Body) != "run-2" {
		t.Errorf("got %v, want run-1 and run-2", got)
	}
}

// Only the address of the OpenTelemetry protocol takes spans: a worker that posts to
// another path is told so.
func TestAnotherPathIsNotFound(t *testing.T) {
	base := start(t, 10)
	if status := send(t, base, "/", "run-1"); status != http.StatusNotFound {
		t.Errorf("status %d, want 404", status)
	}
	if got := receivedWith(t, base, "run-1"); len(got) != 0 {
		t.Errorf("kept %v", got)
	}
}
