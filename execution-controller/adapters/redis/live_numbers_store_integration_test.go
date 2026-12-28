//go:build integration

package redis_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
)

// The Redis store holds the behaviour every ports.LiveNumbersStore shares, as the
// fake does (TestFakeLiveNumbersStore_HoldsTheLiveNumbersStoreContract).
func TestLiveNumbersStore_HoldsTheLiveNumbersStoreContract(t *testing.T) {
	c := executionControllerRedis(t)
	portstest.RunLiveNumbersStoreContract(t, func(*testing.T) ports.LiveNumbersStore {
		return redis.NewLiveNumbersStore(c, time.Minute)
	})
}

// The numbers of an attempt are one key beside its live output's, which expires its
// time to live after the last numbers, also when they left out the query list.
func TestLiveNumbersStore_TheKeyExpiresAfterTheLastNumbers(t *testing.T) {
	c := executionControllerRedis(t)
	ctx := context.Background()
	attempt := uuid.New()
	key := pkgredis.Key("attempt-output:{" + attempt.String() + "}:numbers")
	admin := goredis.NewClient(&goredis.Options{Addr: os.Getenv("REDIS_ADDR"), Password: os.Getenv("REDIS_PASSWORD")})
	t.Cleanup(func() { _ = admin.Del(ctx, key).Err(); _ = admin.Close() })
	left := func() time.Duration {
		ttl, err := admin.PTTL(ctx, key).Result()
		require.NoError(t, err)
		return ttl
	}

	numbers := portstest.LiveNumbersExample()
	require.NoError(t, redis.NewLiveNumbersStore(c, time.Minute).Keep(ctx, attempt, numbers))
	assert.InDelta(t, time.Minute.Seconds(), left().Seconds(), 5)
	numbers.SoFar.Queries, numbers.SameQueries = nil, true
	require.NoError(t, redis.NewLiveNumbersStore(c, time.Hour).Keep(ctx, attempt, numbers))
	assert.InDelta(t, time.Hour.Seconds(), left().Seconds(), 5)

	short := redis.NewLiveNumbersStore(c, 50*time.Millisecond)
	require.NoError(t, short.Keep(ctx, attempt, portstest.LiveNumbersExample()))
	require.Eventually(t, func() bool {
		held, err := short.Read(ctx, attempt)
		return err == nil && len(held) == 0
	}, 5*time.Second, 10*time.Millisecond, "the numbers are gone once their time passed")
}

// No other component's login (compose/redis-users.acl) reads or writes the numbers.
func TestLiveNumbersStore_NoOtherLoginReachesTheNumbers(t *testing.T) {
	c := executionControllerRedis(t)
	ctx := context.Background()
	attempt := uuid.New()
	require.NoError(t, redis.NewLiveNumbersStore(c, time.Minute).Keep(ctx, attempt, portstest.LiveNumbersExample()))
	for _, component := range []string{"agent_chat", "agent_remediation", "catalog", "dead_letter_controller", "release_controller", "remediation",
		"run_controller", "redis_migrate", "topology_controller", "ui"} {
		login := "continuo_" + component
		other := goredis.NewClient(&goredis.Options{Addr: os.Getenv("REDIS_ADDR"), Username: login, Password: "local-" + login})
		t.Cleanup(func() { _ = other.Close() })
		require.NoError(t, other.Ping(ctx).Err(), "%s logs in", login)
		s := redis.NewLiveNumbersStore(other, time.Minute)
		_, err := s.Read(ctx, attempt)
		assert.ErrorContains(t, err, "NOPERM", "%s reads the numbers", login)
		assert.ErrorContains(t, s.Keep(ctx, attempt, portstest.LiveNumbersExample()), "NOPERM", "%s writes the numbers", login)
	}
}
