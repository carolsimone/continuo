package redis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
)

// The key prefixes of the log read relay (after the system's key prefix),
// granted to execution-controller in pkg/streams/contract.yaml: the stream
// every instance reads the reads from, and the stream of each read's pieces.
const (
	logReadRequestsKey = "log-read:requests"
	logReadPrefix      = "log-read:"
	// logReadReaderSuffix names, after a read's stream key, the key that
	// says its reader reads: Open sets it, each Read keeps it for the stall
	// time, and Close deletes it.
	logReadReaderSuffix = ":reader"
)

// Bounds of the relay: the requests stream keeps about the last
// logReadRequestsKept reads, a read's stream expires logReadTTL after its
// last piece, a waiting Write looks again every logReadPoll, and Requests
// waits up to logReadBlock per read of the stream.
const (
	logReadRequestsKept = 1000
	logReadTTL          = 2 * time.Minute
	logReadPoll         = 20 * time.Millisecond
	logReadBlock        = 5 * time.Second
)

// appendLogPiece adds one piece to a read's stream and sets the stream to
// expire, in one step, so no piece outlives the read's expiry whatever stops
// the writer. KEYS[1] = the read's stream; ARGV = the piece's field (d, p or
// e), its value, the time to live in milliseconds.
var appendLogPiece = goredis.NewScript(`
redis.call('XADD', KEYS[1], '*', ARGV[1], ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1
`)

// LogReadStall is how long a read's reader may read nothing before a writer
// of the read stops.
const LogReadStall = 2 * time.Minute

// LogReadRelay is the relay of the reads of attempts' full logs in Redis:
// the stream continuo:log-read:requests, which every instance reads from its
// end, holds the reads asked for, and each read's stream
// continuo:log-read:{<request>} holds the pieces of its log that the reader
// has not taken yet: the reader deletes each piece it takes, and the stream
// expires two minutes after its last piece. The key
// continuo:log-read:{<request>}:reader says the reader reads: Open sets it,
// each Read keeps it for the stall time, and Close deletes it with the
// stream, so a writer of a read nobody reads stops.
type LogReadRelay struct {
	client goredis.Cmdable
	logger *slog.Logger
	stall  time.Duration
}

var _ ports.LogReadRelay = (*LogReadRelay)(nil)

// NewLogReadRelay returns the relay over client, whose writers stop once a
// read's reader read nothing for stall (LogReadStall in production); logger
// hears a read of the requests stream that failed.
func NewLogReadRelay(client goredis.Cmdable, logger *slog.Logger, stall time.Duration) *LogReadRelay {
	return &LogReadRelay{client: client, logger: logger, stall: stall}
}

func (r *LogReadRelay) Open(ctx context.Context, request string) error {
	if err := r.client.Set(ctx, logReadKey(request)+logReadReaderSuffix, "1", r.stall).Err(); err != nil {
		return fmt.Errorf("open the log read %s: %w", request, err)
	}
	return nil
}

func logReadKey(request string) string { return pkgredis.Key(logReadPrefix + "{" + request + "}") }

func (r *LogReadRelay) Ask(ctx context.Context, read workerconn.LogRead) error {
	err := r.client.XAdd(ctx, &goredis.XAddArgs{Stream: pkgredis.Key(logReadRequestsKey), MaxLen: logReadRequestsKept, Approx: true,
		Values: []any{"r", read.Request, "t", read.Worker.TenantID, "w", read.Worker.WorkerID, "a", read.Attempt.String(), "l", read.Location}}).Err()
	if err != nil {
		return fmt.Errorf("ask for the log of attempt %s: %w", read.Attempt, err)
	}
	return nil
}

func (r *LogReadRelay) Requests(ctx context.Context, take func(workerconn.LogRead)) error {
	key := pkgredis.Key(logReadRequestsKey)
	last := "0-0"
	for {
		newest, err := r.client.XRevRangeN(ctx, key, "+", "-", 1).Result()
		if err == nil {
			if len(newest) > 0 {
				last = newest[0].ID
			}
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.logger.Warn("Reading where the log read requests end failed; trying again", "error", err)
		if !sleep(ctx, time.Second) {
			return ctx.Err()
		}
	}
	for {
		res, err := r.client.XRead(ctx, &goredis.XReadArgs{Streams: []string{key, last}, Count: 64, Block: logReadBlock}).Result()
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, goredis.Nil):
			continue
		case err != nil:
			r.logger.Warn("Reading the log read requests failed; trying again", "error", err)
			if !sleep(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		for _, s := range res {
			for _, m := range s.Messages {
				last = m.ID
				read, err := logReadOf(m)
				if err != nil {
					r.logger.Warn("A log read request does not read; it is skipped", "entry", m.ID, "error", err)
					continue
				}
				take(read)
			}
		}
	}
}

// logReadOf reads one entry of the requests stream.
func logReadOf(m goredis.XMessage) (workerconn.LogRead, error) {
	field := func(name string) string {
		s, _ := m.Values[name].(string)
		return s
	}
	attempt, err := uuid.Parse(field("a"))
	if err != nil {
		return workerconn.LogRead{}, fmt.Errorf("attempt %q: %w", field("a"), err)
	}
	return workerconn.LogRead{Request: field("r"), Worker: workerconn.Identity{TenantID: field("t"), WorkerID: field("w")},
		Attempt: attempt, Location: field("l")}, nil
}

func (r *LogReadRelay) Write(ctx context.Context, request string, piece workerconn.LogPiece) error {
	key := logReadKey(request)
	for {
		reading, err := r.client.Exists(ctx, key+logReadReaderSuffix).Result()
		if err != nil {
			return fmt.Errorf("read whether the log read %s is read: %w", request, err)
		}
		if reading == 0 {
			return ports.ErrLogReadClosed
		}
		n, err := r.client.XLen(ctx, key).Result()
		if err != nil {
			return fmt.Errorf("read how far the log read %s lags: %w", request, err)
		}
		if n < ports.LogReadWindow {
			break
		}
		if !sleep(ctx, logReadPoll) {
			return ctx.Err()
		}
	}
	field, value := "d", any(piece.Data)
	switch {
	case piece.Problem != "":
		field, value = "p", piece.Problem
	case piece.End:
		field, value = "e", "1"
	}
	if err := appendLogPiece.Run(ctx, r.client, []string{key}, field, value, logReadTTL.Milliseconds()).Err(); err != nil {
		return fmt.Errorf("relay a piece of the log read %s: %w", request, err)
	}
	return nil
}

func (r *LogReadRelay) Read(ctx context.Context, request, after string, wait time.Duration) ([]workerconn.LogPiece, error) {
	if after == "" {
		after = "0-0"
	}
	key := logReadKey(request)
	if err := r.client.PExpire(ctx, key+logReadReaderSuffix, r.stall).Err(); err != nil {
		return nil, fmt.Errorf("keep the log read %s read: %w", request, err)
	}
	args := &goredis.XReadArgs{Streams: []string{key, after}, Count: ports.LogReadWindow, Block: -1}
	if wait > 0 {
		args.Block = wait
	}
	res, err := r.client.XRead(ctx, args).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the log read %s: %w", request, err)
	}
	var out []workerconn.LogPiece
	var ids []string
	for _, s := range res {
		for _, m := range s.Messages {
			ids = append(ids, m.ID)
			p := workerconn.LogPiece{Cursor: m.ID}
			if d, ok := m.Values["d"].(string); ok {
				p.Data = []byte(d)
			}
			p.Problem, _ = m.Values["p"].(string)
			_, p.End = m.Values["e"]
			out = append(out, p)
		}
	}
	if len(ids) > 0 {
		if err := r.client.XDel(ctx, key, ids...).Err(); err != nil {
			return nil, fmt.Errorf("take the pieces of the log read %s: %w", request, err)
		}
	}
	return out, nil
}

func (r *LogReadRelay) Close(ctx context.Context, request string) error {
	key := logReadKey(request)
	if err := r.client.Del(ctx, key+logReadReaderSuffix, key).Err(); err != nil {
		return fmt.Errorf("forget the log read %s: %w", request, err)
	}
	return nil
}

// sleep waits d, or less when ctx ends; it reports whether ctx is still live.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
