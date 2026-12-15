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
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/testdeps"
)

// executionControllerRedis is a client of the Redis that make test-go brings
// up (REDIS_ADDR), logged in as execution-controller's own login of
// compose/redis-users.acl, which pkg/streams/contract.yaml generates: the
// tests then also prove the login may do all the buffer does.
func executionControllerRedis(t *testing.T) *goredis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		testdeps.Unavailable(t, "REDIS_ADDR not set — skipping the live buffer's Redis tests")
	}
	c := goredis.NewClient(&goredis.Options{Addr: addr, Username: "continuo_execution_controller",
		Password: "local-continuo_execution_controller"})
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Ping(context.Background()).Err(); err != nil {
		testdeps.Unavailable(t, "Redis at %s does not answer as execution-controller's login: %v", addr, err)
	}
	return c
}

// The Redis buffer holds the behaviour every ports.LiveOutputBuffer shares,
// as the fake does (TestFakeLiveOutputBuffer_HoldsTheLiveOutputBufferContract).
func TestLiveOutputBuffer_HoldsTheLiveOutputBufferContract(t *testing.T) {
	c := executionControllerRedis(t)
	portstest.RunLiveOutputBufferContract(t, func(_ *testing.T, maxBytes int) ports.LiveOutputBuffer {
		return redis.NewLiveOutputBuffer(c, maxBytes, time.Minute)
	})
}

// Both keys of an attempt expire their time to live after its last piece.
func TestLiveOutputBuffer_KeysExpireAfterTheLastPiece(t *testing.T) {
	c := executionControllerRedis(t)
	ctx := context.Background()
	b := redis.NewLiveOutputBuffer(c, 1<<20, time.Hour)
	attempt := uuid.New()
	require.NoError(t, b.Append(ctx, attempt, model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Data: []byte("one\n")}))
	stream := pkgredis.Key("attempt-output:{" + attempt.String() + "}")
	admin := goredis.NewClient(&goredis.Options{Addr: os.Getenv("REDIS_ADDR"), Password: os.Getenv("REDIS_PASSWORD")})
	t.Cleanup(func() { _ = admin.Del(ctx, stream, stream+":held").Err(); _ = admin.Close() })
	for _, key := range []string{stream, stream + ":held"} {
		ttl, err := admin.PTTL(ctx, key).Result()
		require.NoError(t, err)
		assert.InDelta(t, time.Hour.Seconds(), ttl.Seconds(), 5, "key %s", key)
	}
}

// execution-controller's login reaches the live buffer's keys and no other
// plain key.
func TestLiveOutputBuffer_TheLoginReachesOnlyItsOwnKeys(t *testing.T) {
	c := executionControllerRedis(t)
	err := c.HSet(context.Background(), pkgredis.Key("uisession:not-ours"), "f", "v").Err()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NOPERM")
}
