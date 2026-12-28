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
	machineClock          machineClock
	workerClock           clockoffset.Estimate
	// python and dbt are the files of the two runtimes, and nil without a telemetry
	// folder.
	python  *pythonSpans
	dbt     *dbtLog
	attempt attempt
	// workerHasAll is true while the worker has every query of the sends before: it
	// took every request since one with the whole list, all of them over one
	// connection. A worker that restarts loses what it took, and its connections with
	// it.
	workerHasAll bool
}

func newSender(url, folder string, started time.Time, tokenFile, cgroupRoot string) *sender {
	s := &sender{
		url: strings.TrimSuffix(url, "/"), tokenFile: tokenFile, cgroupRoot: cgroupRoot,
		// The worker is in the pod's own cluster, so no proxy is asked.
		transport:    &http.Transport{DisableCompression: true, DialContext: (&net.Dialer{Timeout: connectWait}).DialContext},
		clock:        clock{origin: time.Now()},
		machineClock: newMachineClock(started),
		attempt:      attempt{started: started, traceID: make([]byte, 16), spanID: make([]byte, 8)},
	}
	if folder != "" {
		files := os.DirFS(folder)
		s.python, s.dbt = newPythonSpans(files), newDbtLog(files)
	}
	_, _ = rand.Read(s.attempt.traceID)
	_, _ = rand.Read(s.attempt.spanID)
	return s
}

// send makes one send: a request with the metrics, when the container's
// counters can be read, then one with the runtime span and the queries: those of
// the whole attempt in the last send and when the worker may lack some, otherwise
// the ones that ended since the last send. exited is when the node's command ended,
// and zero while it runs. It returns why the worker did not take one of the two.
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
		s.workerHasAll = s.workerHasAll && refused == nil
	}
	s.readRuntime(exited)
	wholeList := !s.workerHasAll || !exited.IsZero()
	if err := s.post(ctx, nodetelemetry.PortTracesPath, token, s.attempt.spans(s.clock.now(), exited, wholeList, &s.workerClock)); err != nil {
		s.workerHasAll = false
		return err
	}
	s.workerHasAll = s.workerHasAll || wholeList
	s.attempt.breakdown.unsent = nil
	return refused
}

// readRuntime reads what the node's runtime wrote into the telemetry folder
// since the last send. What cannot be read stays missing. A last send that is made
// again tells what the first one told, so nothing is read for it.
func (s *sender) readRuntime(exited time.Time) {
	b := &s.attempt.breakdown
	if b.exited {
		return
	}
	if s.dbt != nil {
		at := s.machineClock.look(s.clock.now(), time.Now())
		// A node has one runtime. What another one writes counts for nothing, such as
		// a dbt that the script of a Python node runs.
		if b.runtime != nodetelemetry.NodeRuntimeDbt {
			s.python.read(b, at)
		}
		if b.runtime != nodetelemetry.NodeRuntimePython {
			s.dbt.read(b, at)
		}
	}
	if !exited.IsZero() {
		b.exit(exited.Sub(s.attempt.started))
	}
}

// post sends message to path and returns nil when the worker took it. Every
// answer tells the worker's time. A request that goes over a new connection can
// reach another worker than the one before did, which lacks what that one took.
func (s *sender) post(ctx context.Context, path, token string, message proto.Message) error {
	body, err := proto.Marshal(message)
	if err != nil {
		return err
	}
	var sent, got time.Time
	ctx, cancel := context.WithTimeoutCause(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(connection httptrace.GotConnInfo) {
			sent = s.clock.now()
			s.workerHasAll = s.workerHasAll && connection.Reused
		},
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
	s.workerClock.Note(clockoffset.Exchange{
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
