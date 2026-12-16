// Package logreads serves a person who opens the log of an attempt continuo
// keeps no copy of: the full log lies in the customer's bucket, and only the
// worker can read it.
//
// The execution-controller instance the person reached (Read) asks every
// instance for the log through the relay (ports.LogReadRelay); the instance
// that holds the connection of the attempt's worker (Take) sends the worker a
// ReadLog; the worker answers on that connection (Answer), and the answer
// passes through the relay back to the instance that asked, which passes it
// on. Nothing of the log is stored. While the worker is offline, the read
// says so and names where the log lies in the customer's bucket.
package logreads

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// ErrAttemptNotFound is the error of a read of an attempt execution-controller
// does not hold.
var ErrAttemptNotFound = errors.New("no such attempt")

// ErrNoCustomerLog is the error of a read of an attempt whose exit record
// named no log in the customer's bucket: no container of it started, or it
// has not ended.
var ErrNoCustomerLog = errors.New("the attempt has no log in the customer's bucket")

// ErrNoAnswer is the error of a read the worker did not answer within the
// answer wait.
var ErrNoAnswer = errors.New("the worker did not send the log")

// ErrWorkerProblem is the error, wrapped with the worker's text, of a read
// the worker answered with why it cannot send the log, or whose answer broke.
var ErrWorkerProblem = errors.New("the worker cannot send the log")

// Config is how a read waits.
type Config struct {
	// AnswerWait is how long a read waits for the worker's first piece, and
	// for each next one. Default 30 seconds.
	AnswerWait time.Duration
	// ReadWait is how long one read of the relay waits for a piece. Default
	// 1 second.
	ReadWait time.Duration
}

func (c Config) withDefaults() Config {
	if c.AnswerWait <= 0 {
		c.AnswerWait = 30 * time.Second
	}
	if c.ReadWait <= 0 {
		c.ReadWait = time.Second
	}
	return c
}

// Header is the first event of a read: the worker that runs the attempt,
// whether its connection is up, and where the customer's bucket holds the
// log, with whether that copy is complete.
type Header struct {
	WorkerID string
	Location string
	Complete bool
	WorkerUp bool
}

// Event is one event of a read: its Header first, then the log's bytes.
type Event struct {
	Header *Header
	Data   []byte
}

// Service serves reads of logs from the customer's bucket.
type Service struct {
	cfg      Config
	relay    ports.LogReadRelay
	attempts ports.AttemptWatchReader
	conns    ports.LogReadConnections
	logger   *slog.Logger

	mu sync.Mutex
	// sent are the reads this instance sent a worker, by request, with the
	// worker and when: only that worker's answer is taken, once.
	sent map[string]sentRead
}

type sentRead struct {
	worker workerconn.Identity
	at     time.Time
}

// New returns a Service over the relay, the attempts and the connections
// this instance holds.
func New(cfg Config, relay ports.LogReadRelay, attempts ports.AttemptWatchReader, conns ports.LogReadConnections, logger *slog.Logger) *Service {
	return &Service{cfg: cfg.withDefaults(), relay: relay, attempts: attempts, conns: conns, logger: logger, sent: map[string]sentRead{}}
}

// Read sends the full log of the production attempt number attempt of the
// task to send: a Header, then, while the worker's connection is up, the
// log's bytes as the worker sends them, until the log's end. It returns
// ErrAttemptNotFound, ErrNoCustomerLog, ErrNoAnswer, ErrWorkerProblem (wrapped
// with the worker's text) or send's error.
func (s *Service) Read(ctx context.Context, taskID uuid.UUID, attempt int, send func(Event) error) error {
	a, found, err := s.attempts.ProductionAttempt(ctx, taskID, attempt)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: no production attempt %d of task %s", ErrAttemptNotFound, attempt, taskID)
	}
	return s.read(ctx, a, send)
}

// ReadAttempt is Read of the attempt whose id is id: a production attempt,
// or a node of a release check's leg, which has no task of its own.
func (s *Service) ReadAttempt(ctx context.Context, id uuid.UUID, send func(Event) error) error {
	a, found, err := s.attempts.Attempt(ctx, id)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: no attempt %s", ErrAttemptNotFound, id)
	}
	return s.read(ctx, a, send)
}

// read sends the full log of the attempt a, as Read says.
func (s *Service) read(ctx context.Context, a model.WatchedAttempt, send func(Event) error) error {
	if a.CustomerLog == "" {
		return fmt.Errorf("%w: attempt %s", ErrNoCustomerLog, a.ID)
	}
	if err := send(Event{Header: &Header{WorkerID: a.WorkerID, Location: a.CustomerLog, Complete: a.CustomerLogComplete,
		WorkerUp: a.WorkerUp}}); err != nil {
		return err
	}
	if !a.WorkerUp {
		return nil
	}
	request := uuid.NewString()
	defer func() {
		if err := s.relay.Close(context.WithoutCancel(ctx), request); err != nil {
			s.logger.Warn("Forgetting a log read failed; it expires by itself", "request", request, "error", err)
		}
	}()
	if err := s.relay.Open(ctx, request); err != nil {
		return err
	}
	if err := s.relay.Ask(ctx, workerconn.LogRead{Request: request, Worker: workerconn.Identity{TenantID: a.TenantID, WorkerID: a.WorkerID},
		Attempt: a.ID, Location: a.CustomerLog}); err != nil {
		return err
	}
	after, heard := "", time.Now()
	for {
		pieces, err := s.relay.Read(ctx, request, after, s.cfg.ReadWait)
		if err != nil {
			return err
		}
		if len(pieces) == 0 {
			if time.Since(heard) > s.cfg.AnswerWait {
				return fmt.Errorf("%w within %s", ErrNoAnswer, s.cfg.AnswerWait)
			}
			continue
		}
		heard = time.Now()
		for _, p := range pieces {
			after = p.Cursor
			switch {
			case p.Problem != "":
				return fmt.Errorf("%w: %s", ErrWorkerProblem, p.Problem)
			case p.End:
				return nil
			}
			if err := send(Event{Data: p.Data}); err != nil {
				return err
			}
		}
	}
}

// sentKeep is how long a read this instance sent a worker waits for its
// answer to start: far longer than a reader waits for it.
const sentKeep = 5 * time.Minute

// Take sends a worker the read r when this instance holds its connection,
// and remembers it, so the worker's answer is taken.
func (s *Service) Take(r workerconn.LogRead) {
	s.mu.Lock()
	now := time.Now()
	for request, sent := range s.sent {
		if now.Sub(sent.at) > sentKeep {
			delete(s.sent, request)
		}
	}
	s.sent[r.Request] = sentRead{worker: r.Worker, at: now}
	s.mu.Unlock()
	if s.conns.ReadLog(r) {
		s.logger.Info("Asked a worker for a log in the customer's bucket", "tenant", r.Worker.TenantID, "worker", r.Worker.WorkerID,
			"attempt", r.Attempt, "request", r.Request)
		return
	}
	s.mu.Lock()
	delete(s.sent, r.Request)
	s.mu.Unlock()
}

// answerChunk is how much of a log one piece of the relay carries at most.
const answerChunk = 256 << 10

// Answer takes worker's answer to the read request: the log's bytes from
// body, or, when problem is set, why the worker cannot send them, and passes
// it to the instance that asked. It refuses (refused says why) an answer to a
// read this instance did not send that worker. A body that breaks midway
// ends the read with the break, and is the error.
func (s *Service) Answer(ctx context.Context, worker workerconn.Identity, request, problem string, body io.Reader) (refused string, err error) {
	s.mu.Lock()
	sent, ok := s.sent[request]
	if ok && sent.worker == worker {
		delete(s.sent, request)
	}
	s.mu.Unlock()
	if !ok || sent.worker != worker {
		return fmt.Sprintf("read %q is no read execution-controller asked worker %s for", request, worker.WorkerID), nil
	}
	if problem != "" {
		return "", s.relay.Write(ctx, request, workerconn.LogPiece{Problem: problem})
	}
	buf := make([]byte, answerChunk)
	for {
		n, rerr := fill(body, buf)
		if n > 0 {
			if err := s.relay.Write(ctx, request, workerconn.LogPiece{Data: append([]byte(nil), buf[:n]...)}); err != nil {
				return "", err
			}
		}
		switch {
		case rerr == nil:
			continue
		case errors.Is(rerr, io.EOF):
			return "", s.relay.Write(ctx, request, workerconn.LogPiece{End: true})
		}
		_ = s.relay.Write(context.WithoutCancel(ctx), request, workerconn.LogPiece{Problem: "the worker's answer broke: " + rerr.Error()})
		return "", rerr
	}
}

// fill reads from r until buf is full or r fails, and returns how much it
// read and r's error, io.EOF at the end of r.
func fill(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}
