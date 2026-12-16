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
	// logReadClosedSuffix names, after a read's stream key, the key Close
	// sets, so a writer of the read stops.
	logReadClosedSuffix = ":closed"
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

// LogReadRelay is the relay of the reads of attempts' full logs in Redis:
// the stream continuo:log-read:requests, which every instance reads from its
// end, holds the reads asked for, and each read's stream
// continuo:log-read:{<request>} holds the pieces of its log that the reader
// has not taken yet: the reader deletes each piece it takes, and the stream
// expires two minutes after its last piece. Close deletes the stream and sets
// continuo:log-read:{<request>}:closed for two minutes, so a writer of the
// read stops.
type LogReadRelay struct {
	client goredis.Cmdable
	logger *slog.Logger
}

var _ ports.LogReadRelay = (*LogReadRelay)(nil)

// NewLogReadRelay returns the relay over client; logger hears a read of the
// requests stream that failed.
func NewLogReadRelay(client goredis.Cmdable, logger *slog.Logger) *LogReadRelay {
	return &LogReadRelay{client: client, logger: logger}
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
	var lagging time.Time
	for {
		closed, err := r.client.Exists(ctx, key+logReadClosedSuffix).Result()
		if err != nil {
			return fmt.Errorf("read whether the log read %s is closed: %w", request, err)
		}
		if closed > 0 {
			return ports.ErrLogReadClosed
		}
		n, err := r.client.XLen(ctx, key).Result()
		if err != nil {
			return fmt.Errorf("read how far the log read %s lags: %w", request, err)
		}
		if n < ports.LogReadWindow {
			break
		}
		if lagging.IsZero() {
			lagging = time.Now()
		} else if time.Since(lagging) > ports.LogReadStall {
			return ports.ErrLogReadStalled
		}
		if !sleep(ctx, logReadPoll) {
			return ctx.Err()
		}
	}
	values := []any{"d", piece.Data}
	switch {
	case piece.Problem != "":
		values = []any{"p", piece.Problem}
	case piece.End:
		values = []any{"e", "1"}
	}
	if err := r.client.XAdd(ctx, &goredis.XAddArgs{Stream: pkgredis.Key(logReadPrefix + "{" + request + "}"), Values: values}).Err(); err != nil {
		return fmt.Errorf("relay a piece of the log read %s: %w", request, err)
	}
	if err := r.client.PExpire(ctx, key, logReadTTL).Err(); err != nil {
		return fmt.Errorf("relay a piece of the log read %s: %w", request, err)
	}
	return nil
}

func (r *LogReadRelay) Read(ctx context.Context, request, after string, wait time.Duration) ([]workerconn.LogPiece, error) {
	if after == "" {
		after = "0-0"
	}
	key := logReadKey(request)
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
	if err := r.client.Set(ctx, key+logReadClosedSuffix, "1", logReadTTL).Err(); err != nil {
		return fmt.Errorf("close the log read %s: %w", request, err)
	}
	if err := r.client.Del(ctx, key).Err(); err != nil {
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
