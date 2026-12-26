package redis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
)

// liveOutputPrefix is the key prefix of the live buffer (after the system's
// key prefix), granted to execution-controller in pkg/streams/contract.yaml.
const liveOutputPrefix = "attempt-output:"

// liveOutputReadCount is how many entries one Read returns at most.
const liveOutputReadCount = 256

// appendPiece takes one piece of an attempt's live output, in one step, so two
// instances that take pieces of the same container at once hold each byte
// once.
//
// KEYS[1] = the attempt's stream; KEYS[2] = the attempt's hash, which holds
// per container "s:<c>" (its start is held), "e:<c>" (its end is held),
// "o:<c>" (how far its bytes are held), and "bytes" (the printed bytes the
// stream holds).
// ARGV = kind, container, offset, data, at (Unix nanoseconds), exit code,
// reason, the most printed bytes the stream keeps, the keys' time to live in
// milliseconds.
// It returns 1 when it took the piece, 0 when it held it already.
var appendPiece = goredis.NewScript(`
local kind, c = ARGV[1], ARGV[2]
local taken = 0
if kind == 'started' then
  if redis.call('HSETNX', KEYS[2], 's:' .. c, '1') == 1 then
    redis.call('XADD', KEYS[1], '*', 'k', 'started', 'c', c, 'at', ARGV[5])
    taken = 1
  end
elseif kind == 'ended' then
  if redis.call('HSETNX', KEYS[2], 'e:' .. c, '1') == 1 then
    redis.call('XADD', KEYS[1], '*', 'k', 'ended', 'c', c, 'at', ARGV[5], 'x', ARGV[6], 'r', ARGV[7])
    taken = 1
  end
else
  local held = tonumber(redis.call('HGET', KEYS[2], 'o:' .. c) or '0')
  local off, data = tonumber(ARGV[3]), ARGV[4]
  local stop = off + #data
  if stop > held then
    if off < held then
      data = string.sub(data, held - off + 1)
      off = held
    end
    redis.call('XADD', KEYS[1], '*', 'k', 'printed', 'c', c, 'o', string.format('%d', off), 'd', data)
    redis.call('HSET', KEYS[2], 'o:' .. c, string.format('%d', stop))
    local total = redis.call('HINCRBY', KEYS[2], 'bytes', #data)
    local cap = tonumber(ARGV[8])
    while total > cap do
      local oldest = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)
      if #oldest == 0 then break end
      local fields, n = oldest[1][2], 0
      for i = 1, #fields, 2 do
        if fields[i] == 'd' then n = #fields[i + 1] end
      end
      redis.call('XDEL', KEYS[1], oldest[1][1])
      total = redis.call('HINCRBY', KEYS[2], 'bytes', -n)
    end
    taken = 1
  end
end
redis.call('PEXPIRE', KEYS[1], ARGV[9])
redis.call('PEXPIRE', KEYS[2], ARGV[9])
return taken
`)

// LiveOutputBuffer is the live buffer in Redis: per attempt, a stream
// (continuo:attempt-output:{<attempt>}) whose entries are the pieces of its
// containers' output, and a hash beside it (…:held) that says how far each
// container's output is held. An entry's cursor is its stream entry id. The
// stream keeps at most MaxBytes of printed bytes, the oldest entries going
// first, and both keys expire TTL after the attempt's last piece.
type LiveOutputBuffer struct {
	client   goredis.Cmdable
	maxBytes int
	ttl      time.Duration
}

var _ ports.LiveOutputBuffer = (*LiveOutputBuffer)(nil)

// NewLiveOutputBuffer returns the buffer over client, keeping at most
// maxBytes of an attempt's printed bytes, for ttl after its last piece.
func NewLiveOutputBuffer(client goredis.Cmdable, maxBytes int, ttl time.Duration) *LiveOutputBuffer {
	return &LiveOutputBuffer{client: client, maxBytes: maxBytes, ttl: ttl}
}

// liveOutputKeys are the attempt's stream and hash. The braces make a Redis
// cluster hash both keys of one attempt alike, so they live on one node, as
// the script needs.
func liveOutputKeys(attempt uuid.UUID) (stream, held string) {
	stream = pkgredis.Key(liveOutputPrefix + "{" + attempt.String() + "}")
	return stream, stream + ":held"
}

func (b *LiveOutputBuffer) Held(ctx context.Context, attempt uuid.UUID, container string) (model.OutputHeld, error) {
	_, held := liveOutputKeys(attempt)
	vals, err := b.client.HMGet(ctx, held, "o:"+container, "e:"+container).Result()
	if err != nil {
		return model.OutputHeld{}, fmt.Errorf("read what the live buffer holds of %s of attempt %s: %w", container, attempt, err)
	}
	var h model.OutputHeld
	if s, ok := vals[0].(string); ok {
		if h.UpTo, err = strconv.ParseUint(s, 10, 64); err != nil {
			return model.OutputHeld{}, fmt.Errorf("read what the live buffer holds of %s of attempt %s: %w", container, attempt, err)
		}
	}
	h.Ended = vals[1] != nil
	return h, nil
}

func (b *LiveOutputBuffer) Append(ctx context.Context, attempt uuid.UUID, p model.OutputPiece) error {
	switch p.Kind {
	case model.OutputStarted, model.OutputPrinted, model.OutputEnded:
	default:
		return fmt.Errorf("unknown output kind %q", p.Kind)
	}
	stream, held := liveOutputKeys(attempt)
	at := ""
	if !p.At.IsZero() {
		at = strconv.FormatInt(p.At.UnixNano(), 10)
	}
	err := appendPiece.Run(ctx, b.client, []string{stream, held},
		string(p.Kind), p.Container, strconv.FormatUint(p.Offset, 10), p.Data, at,
		strconv.FormatInt(int64(p.ExitCode), 10), p.Reason, b.maxBytes, b.ttl.Milliseconds()).Err()
	if err != nil {
		return fmt.Errorf("add to the live buffer of attempt %s: %w", attempt, err)
	}
	return nil
}

func (b *LiveOutputBuffer) Running(ctx context.Context, attempt uuid.UUID) ([]string, error) {
	_, held := liveOutputKeys(attempt)
	fields, err := b.client.HKeys(ctx, held).Result()
	if err != nil {
		return nil, fmt.Errorf("read which containers of attempt %s run: %w", attempt, err)
	}
	return running(fields), nil
}

// running names, in name order, the containers the hash's fields hold a
// start ("s:<container>") and no end ("e:<container>") of.
func running(fields []string) []string {
	ended := map[string]bool{}
	for _, f := range fields {
		if c, ok := strings.CutPrefix(f, "e:"); ok {
			ended[c] = true
		}
	}
	var out []string
	for _, f := range fields {
		if c, ok := strings.CutPrefix(f, "s:"); ok && !ended[c] {
			out = append(out, c)
		}
	}
	slices.Sort(out)
	return out
}

// validCursor reports whether cursor has the form of a stream entry id: two
// whole numbers that fit 64 bits, joined by '-'.
func validCursor(cursor string) bool {
	ms, seq, ok := strings.Cut(cursor, "-")
	if !ok {
		return false
	}
	for _, part := range []string{ms, seq} {
		if part == "" || strings.Trim(part, "0123456789") != "" {
			return false
		}
		if _, err := strconv.ParseUint(part, 10, 64); err != nil {
			return false
		}
	}
	return true
}

func (b *LiveOutputBuffer) Read(ctx context.Context, attempt uuid.UUID, after string, wait time.Duration) ([]model.OutputEntry, error) {
	if after == "" {
		after = "0-0"
	} else if !validCursor(after) {
		return nil, ports.ErrInvalidCursor
	}
	stream, _ := liveOutputKeys(attempt)
	args := &goredis.XReadArgs{Streams: []string{stream, after}, Count: liveOutputReadCount, Block: -1}
	if wait > 0 {
		// Redis waits whole milliseconds, and without end when they are 0.
		args.Block = (wait + time.Millisecond - 1).Truncate(time.Millisecond)
	}
	res, err := b.client.XRead(ctx, args).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the live buffer of attempt %s: %w", attempt, err)
	}
	var out []model.OutputEntry
	for _, s := range res {
		for _, m := range s.Messages {
			e, err := entryOf(m)
			if err != nil {
				return nil, fmt.Errorf("read the live buffer of attempt %s: entry %s: %w", attempt, m.ID, err)
			}
			out = append(out, e)
		}
	}
	return out, nil
}

// entryOf reads one stream entry the script wrote.
func entryOf(m goredis.XMessage) (model.OutputEntry, error) {
	field := func(name string) string {
		s, _ := m.Values[name].(string)
		return s
	}
	e := model.OutputEntry{Cursor: m.ID, OutputPiece: model.OutputPiece{Kind: model.OutputKind(field("k")), Container: field("c")}}
	if at := field("at"); at != "" {
		ns, err := strconv.ParseInt(at, 10, 64)
		if err != nil {
			return model.OutputEntry{}, fmt.Errorf("time %q: %w", at, err)
		}
		e.At = time.Unix(0, ns).UTC()
	}
	switch e.Kind {
	case model.OutputPrinted:
		off, err := strconv.ParseUint(field("o"), 10, 64)
		if err != nil {
			return model.OutputEntry{}, fmt.Errorf("offset %q: %w", field("o"), err)
		}
		e.Offset, e.Data = off, []byte(field("d"))
	case model.OutputEnded:
		code, err := strconv.ParseInt(field("x"), 10, 32)
		if err != nil {
			return model.OutputEntry{}, fmt.Errorf("exit code %q: %w", field("x"), err)
		}
		e.ExitCode, e.Reason = int32(code), field("r")
	case model.OutputStarted:
	default:
		return model.OutputEntry{}, fmt.Errorf("unknown kind %q", e.Kind)
	}
	return e, nil
}
