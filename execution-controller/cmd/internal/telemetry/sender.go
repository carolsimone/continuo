package telemetry

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/cgroup"
	"github.com/carolsimone/continuo/pkg/clockoffset"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// answerLimit is how much of an answer's body is read, so that the connection
// serves the next request too. The worker's answers have an empty one.
const answerLimit = 4 << 10

// sender sends the numbers of one attempt to the worker's telemetry port.
type sender struct {
	url                   string
	tokenFile, cgroupRoot string
	transport             *http.Transport
	clock                 clock
	worker                clockoffset.Estimate
	attempt               attempt
}

func newSender(url string, started time.Time, tokenFile, cgroupRoot string) *sender {
	s := &sender{
		url: strings.TrimSuffix(url, "/"), tokenFile: tokenFile, cgroupRoot: cgroupRoot,
		// The worker is in the pod's own cluster, so no proxy is asked. A
		// connection nobody answers would outlive the request it is for by
		// minutes, so it has a limit of its own.
		transport: &http.Transport{DisableCompression: true, DialContext: (&net.Dialer{Timeout: pace}).DialContext},
		clock:     clock{origin: time.Now()},
		attempt:   attempt{started: started, traceID: make([]byte, 16), spanID: make([]byte, 8)},
	}
	_, _ = rand.Read(s.attempt.traceID)
	_, _ = rand.Read(s.attempt.spanID)
	return s
}

// send makes one send: a request with the metrics, when the container's
// counters can be read, then one with the runtime span. exited is when the
// node's command ended, and zero while it runs. It returns why the worker did
// not take one of the two.
func (s *sender) send(ctx context.Context, exited time.Time) error {
	raw, err := os.ReadFile(s.tokenFile)
	if err != nil {
		return fmt.Errorf("cannot read the pod token: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	var refused error
	// Without counters, as on cgroup v1, the CPU time and the memory stay "not
	// measured".
	if usage, err := cgroup.Read(s.cgroupRoot); err == nil {
		refused = s.post(ctx, nodetelemetry.PortMetricsPath, token, s.attempt.metrics(usage, s.clock.now()))
	}
	if err := s.post(ctx, nodetelemetry.PortTracesPath, token, s.attempt.spans(s.clock.now(), exited, &s.worker)); err != nil {
		return err
	}
	return refused
}

// post sends message to path and returns nil when the worker took it. Every
// answer tells the worker's time.
func (s *sender) post(ctx context.Context, path, token string, message proto.Message) error {
	body, err := proto.Marshal(message)
	if err != nil {
		return err
	}
	var sent, got time.Time
	ctx, cancel := context.WithTimeoutCause(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn:              func(httptrace.GotConnInfo) { sent = s.clock.now() },
		GotFirstResponseByte: func() { got = s.clock.now() },
	}), requestWait, errNoAnswer)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", nodetelemetry.PortContentType)
	request.Header.Set("Authorization", "Bearer "+token)
	answer, err := s.transport.RoundTrip(request)
	if err != nil {
		return fmt.Errorf("%s: %w", request.URL, err)
	}
	defer func() { _ = answer.Body.Close() }()
	_, _ = io.CopyN(io.Discard, answer.Body, answerLimit)
	s.worker.Note(clockoffset.Exchange{
		Sent: sent, Received: headerTime(answer, nodetelemetry.PortReceivedAtHeader),
		Answered: headerTime(answer, nodetelemetry.PortAnsweredAtHeader), Got: got,
	})
	if answer.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: the worker answered %s", request.URL, answer.Status)
	}
	return nil
}

// headerTime is the time the header name of answer gives, in nanoseconds
// since 1970-01-01 UTC, and zero when it gives none.
func headerTime(answer *http.Response, name string) time.Time {
	nanos, err := strconv.ParseInt(answer.Header.Get(name), 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(0, nanos)
}

// clock tells the time as the machine's clock had it at origin, plus the time
// since. A machine can set its clock while the attempt runs, for example soon
// after it booted, and that moves none of the attempt's times.
type clock struct{ origin time.Time }

func (c clock) now() time.Time { return c.origin.Add(time.Since(c.origin)) }
