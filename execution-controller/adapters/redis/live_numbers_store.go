package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

// keepNumbers puts the newest live numbers of an attempt in the place of the ones
// before, in one step with their time to live.
//
// KEYS[1] = the attempt's hash of live numbers.
// ARGV = the numbers, the query list (empty when it is the one the hash holds), the
// key's time to live in milliseconds.
// It returns 1 when it took the numbers, and 0 when they leave out a query list the
// hash does not hold: a hash that exists always holds one.
var keepNumbers = goredis.NewScript(`
if ARGV[2] ~= '' then
  redis.call('HSET', KEYS[1], 'now', ARGV[1], 'queries', ARGV[2])
elseif redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('HSET', KEYS[1], 'now', ARGV[1])
else
  return 0
end
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1
`)

// LiveNumbersStore holds the live numbers in Redis: per attempt a hash
// (continuo:attempt-output:{<attempt>}:numbers), beside the keys of its live output.
// Its field now is the newest numbers and its field queries the attempt's query
// list, both in JSON. The list is written only when it changed. The key expires TTL
// after the last numbers.
type LiveNumbersStore struct {
	client goredis.Cmdable
	ttl    time.Duration
}

var _ ports.LiveNumbersStore = (*LiveNumbersStore)(nil)

// NewLiveNumbersStore returns the store over client, keeping an attempt's numbers
// for ttl after the last ones.
func NewLiveNumbersStore(client goredis.Cmdable, ttl time.Duration) *LiveNumbersStore {
	return &LiveNumbersStore{client: client, ttl: ttl}
}

// liveNumbersKey is the attempt's hash of live numbers.
func liveNumbersKey(attempt uuid.UUID) string {
	stream, _ := liveOutputKeys(attempt)
	return stream + ":numbers"
}

// heldNumbers is the JSON form of an attempt's live numbers without its query list.
type heldNumbers struct {
	At          time.Time             `json:"at"`
	Stage       string                `json:"stage"`
	MemoryBytes *int64                `json:"memory_bytes,omitempty"`
	Waiting     *waitingQuery         `json:"waiting,omitempty"`
	SoFar       *events.NodeTelemetry `json:"so_far"`
}

type waitingQuery struct {
	Position         int64  `json:"position"`
	Kind             string `json:"kind"`
	TimeMicroseconds int64  `json:"time_microseconds"`
}

// Keep implements ports.LiveNumbersStore.
func (s *LiveNumbersStore) Keep(ctx context.Context, attempt uuid.UUID, n model.KeptNumbers) error {
	held := heldNumbers{At: n.At, Stage: string(n.Stage), MemoryBytes: n.MemoryBytes, SoFar: events.NodeTelemetryOf(&n.SoFar)}
	if q := n.Waiting; q != nil {
		held.Waiting = &waitingQuery{Position: q.Position, Kind: q.Kind, TimeMicroseconds: q.Time.Microseconds()}
	}
	var queries []byte
	if !n.SameQueries {
		var err error
		if queries, err = json.Marshal(held.SoFar.Queries); err != nil {
			return fmt.Errorf("write down the queries of attempt %s: %w", attempt, err)
		}
	}
	held.SoFar.Queries = nil
	now, err := json.Marshal(held)
	if err != nil {
		return fmt.Errorf("write down the live numbers of attempt %s: %w", attempt, err)
	}
	taken, err := keepNumbers.Run(ctx, s.client, []string{liveNumbersKey(attempt)}, now, queries, s.ttl.Milliseconds()).Int()
	if err != nil {
		return fmt.Errorf("keep the live numbers of attempt %s: %w", attempt, err)
	}
	if taken == 0 {
		return ports.ErrNoQueryList
	}
	return nil
}

// Read implements ports.LiveNumbersStore. However many attempts it reads, it is one
// round trip to Redis.
func (s *LiveNumbersStore) Read(ctx context.Context, attempts ...uuid.UUID) (map[uuid.UUID]model.KeptNumbers, error) {
	hashes := make([]*goredis.SliceCmd, len(attempts))
	if _, err := s.client.Pipelined(ctx, func(p goredis.Pipeliner) error {
		for i, attempt := range attempts {
			hashes[i] = p.HMGet(ctx, liveNumbersKey(attempt), "now", "queries")
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read the live numbers of %d attempts: %w", len(attempts), err)
	}
	out := make(map[uuid.UUID]model.KeptNumbers, len(attempts))
	for i, attempt := range attempts {
		vals := hashes[i].Val()
		now, _ := vals[0].(string)
		queries, _ := vals[1].(string)
		if now == "" || queries == "" {
			continue
		}
		numbers, err := numbersOf(now, queries)
		if err != nil {
			return nil, fmt.Errorf("read the live numbers of attempt %s: %w", attempt, err)
		}
		out[attempt] = numbers
	}
	return out, nil
}

// numbersOf reads the two fields of an attempt's hash.
func numbersOf(now, queries string) (model.KeptNumbers, error) {
	held := heldNumbers{SoFar: &events.NodeTelemetry{}}
	if err := json.Unmarshal([]byte(now), &held); err != nil {
		return model.KeptNumbers{}, err
	}
	if err := json.Unmarshal([]byte(queries), &held.SoFar.Queries); err != nil {
		return model.KeptNumbers{}, fmt.Errorf("the query list: %w", err)
	}
	out := model.KeptNumbers{At: held.At, LiveNumbers: pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStage(held.Stage), MemoryBytes: held.MemoryBytes,
		SoFar: *held.SoFar.ToDomain()}}
	if q := held.Waiting; q != nil {
		out.Waiting = &pkgmodel.WaitingQuery{Position: q.Position, Kind: q.Kind, Time: time.Duration(q.TimeMicroseconds) * time.Microsecond}
	}
	return out, nil
}
