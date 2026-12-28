// Package liveoutput passes what the containers of a running attempt print, and
// the attempt's live numbers, from the worker to the people who watch the
// attempt.
//
// The worker sends each container's output on an Output call of its
// connection (adapters/workergrpc): Open checks the attempt is the worker's
// own and answers what the live buffer holds of the container, and Take puts
// each piece into the buffer, which takes each byte once. It sends the
// attempt's live numbers on a Numbers call: OpenNumbers makes the same check,
// and TakeNumbers puts the newest numbers in the place of the ones before.
// Watch serves a watch of a production attempt (adapters/internalgrpc): the
// entries the buffer holds after a cursor, then each new one, beside the
// attempt's newest live numbers, its acceptance, its worker's connection, and
// its end. LiveNumbers answers the newest live numbers of many attempts at once,
// for the page of a run.
package liveoutput

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// maxContainerName is the longest container name Kubernetes takes.
const maxContainerName = 253

// ErrAttemptNotFound is the error of a watch of an attempt
// execution-controller holds no production attempt for.
var ErrAttemptNotFound = errors.New("no production attempt of that task and number")

// ErrMalformed is the error of a piece or a request no worker or viewer
// sends: a chunk over workerprotocol.OutputChunkBytes, a piece of no known
// kind, live numbers of no known stage, or a cursor of no entry's form.
var ErrMalformed = errors.New("malformed live output")

// Config is how a watch waits.
type Config struct {
	// Poll is how often a watch reads the attempt and its worker's lease.
	Poll time.Duration
	// ReadWait is how long one read of the buffer waits for a new entry.
	ReadWait time.Duration
	// NumbersEvery is how often a watch reads the live numbers of an attempt that
	// runs.
	NumbersEvery time.Duration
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
	if c.NumbersEvery <= 0 {
		c.NumbersEvery = time.Second
	}
	if c.Drain <= 0 {
		c.Drain = 20 * time.Second
	}
	return c
}

// Service passes live output and live numbers from the workers to the watches.
type Service struct {
	cfg      Config
	buffer   ports.LiveOutputBuffer
	numbers  ports.LiveNumbersStore
	attempts ports.AttemptWatchReader
	logger   *slog.Logger
}

// New returns a Service over the buffer, the live numbers store and the attempt
// reader.
func New(cfg Config, buffer ports.LiveOutputBuffer, numbers ports.LiveNumbersStore, attempts ports.AttemptWatchReader, logger *slog.Logger) *Service {
	return &Service{cfg: cfg.withDefaults(), buffer: buffer, numbers: numbers, attempts: attempts, logger: logger}
}

// notItsAttempt says, for a person, that the attempt is not the worker's. It is
// empty when it is.
func (s *Service) notItsAttempt(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID) (string, error) {
	a, found, err := s.attempts.Attempt(ctx, attempt)
	if err != nil {
		return "", err
	}
	if !found || a.TenantID != worker.TenantID || a.WorkerID != worker.WorkerID {
		return fmt.Sprintf("attempt %s is not an attempt of worker %s", attempt, worker.WorkerID), nil
	}
	return "", nil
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
	if refused, err := s.notItsAttempt(ctx, worker, attempt); refused != "" || err != nil {
		return model.OutputHeld{}, refused, err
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

// OpenNumbers says why the worker may not send live numbers of the attempt, for a
// person: it is not the worker's. It is empty when the worker may.
func (s *Service) OpenNumbers(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID) (refused string, err error) {
	return s.notItsAttempt(ctx, worker, attempt)
}

// TakeNumbers puts the newest live numbers of an attempt, of a call OpenNumbers
// opened, in the place of the ones before.
func (s *Service) TakeNumbers(ctx context.Context, attempt uuid.UUID, numbers pkgmodel.LiveNumbers) error {
	if !numbers.Stage.IsValid() {
		return fmt.Errorf("%w: numbers of the stage %q", ErrMalformed, numbers.Stage)
	}
	return s.numbers.Keep(ctx, attempt, model.KeptNumbers{At: time.Now().UTC(), LiveNumbers: numbers})
}

// Watch sends the live output of the production attempt number attempt of
// the task to send: every entry the buffer holds after the cursor after (from
// the first, when it is empty), then each new entry as it comes; the
// attempt's live numbers every NumbersEvery, when there are newer ones; the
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
		wait := s.cfg.ReadWait
		if !a.Ended() {
			wait = min(wait, max(0, time.Until(w.numbersDue)))
		}
		entries, err := s.buffer.Read(ctx, a.ID, w.cursor, wait)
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
			if time.Until(w.numbersDue) <= 0 {
				if err := s.sendNumbers(ctx, a.ID, &w, send); err != nil {
					return err
				}
				w.numbersDue = time.Now().Add(s.cfg.NumbersEvery)
			}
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

// LiveNumbers returns the newest live numbers, query lists included, of the tenant's
// production attempts that named names, by name. An attempt that sent none, or whose
// numbers the store forgot, one execution-controller does not hold and one of another
// tenant are left out. An attempt that ended keeps its last numbers until the store
// forgets them.
func (s *Service) LiveNumbers(ctx context.Context, tenantID string, named []model.TaskAttempt) (map[model.TaskAttempt]model.KeptNumbers, error) {
	ids, err := s.attempts.ProductionAttempts(ctx, tenantID, named)
	if err != nil {
		return nil, err
	}
	held, err := s.numbers.Read(ctx, slices.Collect(maps.Values(ids))...)
	if err != nil {
		return nil, err
	}
	out := make(map[model.TaskAttempt]model.KeptNumbers, len(held))
	for name, id := range ids {
		if numbers, found := held[id]; found {
			out[name] = numbers
		}
	}
	return out, nil
}

// watch is where one watch stands: the cursor of the last entry it sent,
// whether it sent the acceptance, the connection state and the live numbers it
// sent last, when it reads those numbers again, and when it first read the
// attempt ended.
type watch struct {
	cursor      string
	accepted    bool
	sentConn    *model.WorkerConnectionState
	sentNumbers *model.KeptNumbers
	numbersDue  time.Time
	endedSeen   time.Time
}

// sendNumbers sends the attempt's live numbers, unless w sent them already. The
// query list goes ahead of them, with the first ones and whenever it changed.
func (s *Service) sendNumbers(ctx context.Context, attempt uuid.UUID, w *watch, send func(model.WatchEvent) error) error {
	held, err := s.numbers.Read(ctx, attempt)
	if err != nil {
		return err
	}
	numbers, found := held[attempt]
	if !found || w.sentNumbers != nil && reflect.DeepEqual(numbers, *w.sentNumbers) {
		return nil
	}
	queries := numbers.SoFar.Queries
	if w.sentNumbers == nil || !reflect.DeepEqual(queries, w.sentNumbers.SoFar.Queries) {
		if err := send(model.WatchEvent{Queries: &queries}); err != nil {
			return err
		}
	}
	w.sentNumbers = &numbers
	alone := numbers
	alone.SoFar.Queries = nil
	return send(model.WatchEvent{Numbers: &alone})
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
