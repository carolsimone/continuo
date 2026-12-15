// Package liveoutput passes what the containers of a running attempt print
// from the worker to the people who watch the attempt.
//
// The worker sends each container's output on an Output call of its
// connection (adapters/workergrpc): Open checks the attempt is the worker's
// own and answers what the live buffer holds of the container, and Take puts
// each piece into the buffer, which takes each byte once. Watch serves a
// watch of a production attempt (adapters/internalgrpc): the entries the
// buffer holds after a cursor, then each new one, beside the attempt's
// acceptance, its worker's connection, and its end.
package liveoutput

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// maxContainerName is the longest container name Kubernetes takes.
const maxContainerName = 253

// ErrAttemptNotFound is the error of a watch of an attempt
// execution-controller holds no production attempt for.
var ErrAttemptNotFound = errors.New("no production attempt of that task and number")

// ErrMalformed is the error of a piece or a request no worker or viewer
// sends: a chunk over workerprotocol.OutputChunkBytes, a piece of no known
// kind, or a cursor of no entry's form.
var ErrMalformed = errors.New("malformed live output")

// Config is how a watch waits.
type Config struct {
	// Poll is how often a watch reads the attempt and its worker's lease.
	Poll time.Duration
	// ReadWait is how long one read of the buffer waits for a new entry.
	ReadWait time.Duration
	// Drain is how long a watch of an attempt that ended waits for the ends
	// of the containers that started before it sends the attempt's end:
	// longer than the worker waits before it opens a broken Output call
	// again (15 seconds at most).
	Drain time.Duration
}

func (c Config) withDefaults() Config {
	if c.Poll <= 0 {
		c.Poll = 2 * time.Second
	}
	if c.ReadWait <= 0 {
		c.ReadWait = time.Second
	}
	if c.Drain <= 0 {
		c.Drain = 20 * time.Second
	}
	return c
}

// Service passes live output from the workers to the watches.
type Service struct {
	cfg      Config
	buffer   ports.LiveOutputBuffer
	attempts ports.AttemptWatchReader
	logger   *slog.Logger
}

// New returns a Service over the buffer and the attempt reader.
func New(cfg Config, buffer ports.LiveOutputBuffer, attempts ports.AttemptWatchReader, logger *slog.Logger) *Service {
	return &Service{cfg: cfg.withDefaults(), buffer: buffer, attempts: attempts, logger: logger}
}

// Open opens the output of container of the attempt for the worker: it
// refuses an attempt that is not the worker's (refused says why, for a
// person) and a container name Kubernetes would not take, takes the
// container's start, at startedAt, and returns what the buffer holds of the
// container.
func (s *Service) Open(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, container string, startedAt time.Time) (model.OutputHeld, string, error) {
	if container == "" || len(container) > maxContainerName {
		return model.OutputHeld{}, fmt.Sprintf("the container name %q is empty or longer than %d bytes", container, maxContainerName), nil
	}
	a, found, err := s.attempts.Attempt(ctx, attempt)
	if err != nil {
		return model.OutputHeld{}, "", err
	}
	if !found || a.TenantID != worker.TenantID || a.WorkerID != worker.WorkerID {
		return model.OutputHeld{}, fmt.Sprintf("attempt %s is not an attempt of worker %s", attempt, worker.WorkerID), nil
	}
	if err := s.buffer.Append(ctx, attempt, model.OutputPiece{Container: container, Kind: model.OutputStarted, At: startedAt}); err != nil {
		return model.OutputHeld{}, "", err
	}
	held, err := s.buffer.Held(ctx, attempt, container)
	if err != nil {
		return model.OutputHeld{}, "", err
	}
	return held, "", nil
}

// Take puts one piece of a container's output, of a call Open opened, into
// the buffer.
func (s *Service) Take(ctx context.Context, attempt uuid.UUID, piece model.OutputPiece) error {
	switch piece.Kind {
	case model.OutputPrinted:
		if len(piece.Data) > workerprotocol.OutputChunkBytes {
			return fmt.Errorf("%w: a chunk of %d bytes is over %d", ErrMalformed, len(piece.Data), workerprotocol.OutputChunkBytes)
		}
	case model.OutputEnded:
	default:
		return fmt.Errorf("%w: a piece of kind %q", ErrMalformed, piece.Kind)
	}
	return s.buffer.Append(ctx, attempt, piece)
}

// Watch sends the live output of the production attempt number attempt of
// the task to send: every entry the buffer holds after the cursor after (from
// the first, when it is empty), then each new entry as it comes; the
// worker's acceptance once, and the worker's connection whenever it changes,
// from a read of the attempt every Poll. Once the attempt ended, it sends
// what is left of its output, waiting until the buffer holds the end of
// every container whose start it holds, or Drain passed, then the attempt's
// status, and returns nil. It returns ErrAttemptNotFound for an attempt it
// holds no production attempt for, ErrMalformed for a cursor that is no
// entry's, and send's error when send fails.
func (s *Service) Watch(ctx context.Context, taskID uuid.UUID, attempt int, after string, send func(model.WatchEvent) error) error {
	a, found, err := s.attempts.ProductionAttempt(ctx, taskID, attempt)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: attempt %d of task %s", ErrAttemptNotFound, attempt, taskID)
	}
	w := watch{cursor: after}
	polled := time.Now()
	for first := true; ; first = false {
		entries, err := s.buffer.Read(ctx, a.ID, w.cursor, s.cfg.ReadWait)
		if errors.Is(err, ports.ErrInvalidCursor) {
			return fmt.Errorf("%w: the cursor %q: %w", ErrMalformed, w.cursor, err)
		}
		if err != nil {
			return err
		}
		if first {
			// Sent once the first read checked the cursor, so a watch
			// from a cursor of no entry's form sends nothing.
			if err := w.state(a, send); err != nil {
				return err
			}
		}
		for _, e := range entries {
			if err := send(model.WatchEvent{Entry: &e}); err != nil {
				return err
			}
			w.cursor = e.Cursor
		}
		if time.Since(polled) >= s.cfg.Poll {
			polled = time.Now()
			now, found, err := s.attempts.Attempt(ctx, a.ID)
			if err != nil {
				return err
			}
			if found {
				a = now
				if err := w.state(a, send); err != nil {
					return err
				}
			}
		}
		if !a.Ended() {
			continue
		}
		if w.endedSeen.IsZero() {
			w.endedSeen = time.Now()
		}
		if len(entries) > 0 {
			continue
		}
		running, err := s.buffer.Running(ctx, a.ID)
		if err != nil {
			return err
		}
		if len(running) == 0 || time.Since(w.endedSeen) >= s.cfg.Drain {
			// The last pieces can land between the read above and the
			// question which containers run: reading on, with no wait,
			// until a read finds nothing sends them. A container that
			// started among them (a worker that opened its call late) is
			// waited for like the others, until the drain time passed.
			started := false
			for {
				last, err := s.buffer.Read(ctx, a.ID, w.cursor, 0)
				if err != nil {
					return err
				}
				if len(last) == 0 {
					break
				}
				for _, e := range last {
					if err := send(model.WatchEvent{Entry: &e}); err != nil {
						return err
					}
					w.cursor = e.Cursor
					started = started || e.Kind == model.OutputStarted
				}
			}
			if !started || time.Since(w.endedSeen) >= s.cfg.Drain {
				return send(model.WatchEvent{Ended: a.Status})
			}
		}
	}
}

// watch is where one watch stands: the cursor of the last entry it sent,
// whether it sent the acceptance, the connection state it sent last, and when
// it first read the attempt ended.
type watch struct {
	cursor    string
	accepted  bool
	sentConn  *model.WorkerConnectionState
	endedSeen time.Time
}

// state sends the acceptance of a, once, and the state of its worker's
// connection, when it changed.
func (w *watch) state(a model.WatchedAttempt, send func(model.WatchEvent) error) error {
	if a.AcceptedAt != nil && !w.accepted {
		if err := send(model.WatchEvent{Accepted: a.AcceptedAt}); err != nil {
			return err
		}
		w.accepted = true
	}
	if a.WorkerID == "" {
		return nil
	}
	conn := a.ConnectionState()
	if w.sentConn != nil && w.sentConn.Equal(conn) {
		return nil
	}
	if err := send(model.WatchEvent{Connection: &conn}); err != nil {
		return err
	}
	w.sentConn = &conn
	return nil
}
