//go:build integration

package redis_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
)

// The Redis relay, logged in as execution-controller's own login, holds the
// behaviour every ports.LogReadRelay shares, as the fake does
// (TestFakeLogReadRelay_HoldsTheLogReadRelayContract).
func TestLogReadRelay_HoldsTheLogReadRelayContract(t *testing.T) {
	c := executionControllerRedis(t)
	portstest.RunLogReadRelayContract(t, func(*testing.T) ports.LogReadRelay {
		return redis.NewLogReadRelay(c, slog.New(slog.DiscardHandler))
	})
}

// A read's stream expires two minutes after its last piece, so a reader that
// left leaves nothing behind for long.
func TestLogReadRelay_AReadExpiresAfterItsLastPiece(t *testing.T) {
	c := executionControllerRedis(t)
	ctx := context.Background()
	relay := redis.NewLogReadRelay(c, slog.New(slog.DiscardHandler))
	request := uuid.NewString()
	require.NoError(t, relay.Write(ctx, request, workerconn.LogPiece{Data: []byte("one\n")}))
	ttl, err := c.PTTL(ctx, pkgredis.Key("log-read:{"+request+"}")).Result()
	require.NoError(t, err)
	assert.Positive(t, ttl)
	assert.LessOrEqual(t, ttl.Minutes(), 2.0)
	require.NoError(t, relay.Close(ctx, request))
}
