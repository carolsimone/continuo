package telemetrysends

import (
	"context"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// readTimeout is how long one read of the cluster's keys may take.
const readTimeout = 10 * time.Second

// keyring keeps the keys with which the cluster signs its tokens.
type keyring struct {
	source ports.TokenKeys
	// unknownKeyEvery is the least time between a read and the next one a token
	// of an unknown key asks for.
	unknownKeyEvery time.Duration

	mu sync.Mutex
	// keys are the ones read last, nil before the first read that worked. They
	// stay when a later read fails.
	keys ports.KeySet
	// problem is why the last read failed, empty when it worked, and readAt when
	// it ended, zero before the first one.
	problem string
	readAt  time.Time
	// reading is the read under way, closed when it ends; nil while there is
	// none.
	reading chan struct{}

	// ended receives a value after each read.
	ended chan struct{}
}

// open returns what token says and the issuer its cluster's tokens name. A
// token of a key the ring does not have makes it read the keys again, unless
// it has just done so.
func (k *keyring) open(ctx context.Context, token string) (telemetry.Claims, string, *telemetry.Refusal) {
	keys, _ := k.held()
	if keys != nil {
		if claims, refusal := keys.Open(token); refusal == nil || refusal.Reason != telemetry.ReasonUnknownKey {
			return claims, keys.Issuer(), refusal
		}
	}
	k.read(ctx, k.unknownKeyEvery)
	keys, problem := k.held()
	if keys != nil {
		// A key that is still unknown says nothing of the token while the keys
		// cannot be read again.
		if claims, refusal := keys.Open(token); refusal == nil || refusal.Reason != telemetry.ReasonUnknownKey || problem == "" {
			return claims, keys.Issuer(), refusal
		}
	}
	return telemetry.Claims{}, "", telemetry.Refuse(telemetry.ReasonKeysUnreadable, "the worker cannot check pod tokens now")
}

// held returns the keys, nil when the ring has none, and why the last read
// failed.
func (k *keyring) held() (ports.KeySet, string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.keys, k.problem
}

// last returns why the last read failed, empty when it worked, and when it
// ended, zero before the first one.
func (k *keyring) last() (string, time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.problem, k.readAt
}

// read reads the keys and returns once they are read, or ctx ended. It joins a
// read under way, so many callers cause one, and reads nothing when the last
// read ended less than notWithin ago.
func (k *keyring) read(ctx context.Context, notWithin time.Duration) {
	k.mu.Lock()
	if k.reading == nil {
		if !k.readAt.IsZero() && time.Since(k.readAt) < notWithin {
			k.mu.Unlock()
			return
		}
		k.reading = make(chan struct{})
		// The read goes on when the caller gives up, for the others.
		go k.readNow(context.WithoutCancel(ctx), k.reading)
	}
	reading := k.reading
	k.mu.Unlock()
	select {
	case <-reading:
	case <-ctx.Done():
	}
}

func (k *keyring) readNow(ctx context.Context, done chan struct{}) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	keys, err := k.source.Read(ctx)
	k.mu.Lock()
	defer k.mu.Unlock()
	k.readAt, k.problem, k.reading = time.Now(), "", nil
	switch {
	case err == nil:
		k.keys = keys
	case k.keys == nil:
		k.problem = "the worker cannot read the keys the cluster signs pod tokens with, so it takes no node telemetry: " + err.Error()
	default:
		k.problem = "the worker cannot read again the keys the cluster signs pod tokens with, so it takes no token of a new key: " + err.Error()
	}
	close(done)
	select {
	case k.ended <- struct{}{}:
	default:
	}
}
