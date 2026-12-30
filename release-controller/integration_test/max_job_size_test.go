//go:build integration

package integration_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/pkg/testdeps"
	redisadapter "github.com/carolsimone/continuo/release-controller/adapters/redis"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A maximum Job size told on worker.max_job_size.told:v1 reaches
// release-controller's copy of that tenant alone, a changed one replaces it,
// and one told earlier that arrives last does not.
func TestIntegration_MaxJobSizeToldReachesTheTenantsCopy(t *testing.T) {
	_, deps, db := setup(t)
	defer db.Close()
	_, err := db.Exec("TRUNCATE worker_max_job_sizes")
	require.NoError(t, err)
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		testdeps.Unavailable(t, "REDIS_ADDR not set")
	}
	rc := goredis.NewClient(&goredis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	defer rc.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	key := pkgredis.Key(streams.WorkerMaxJobSizeToldV1)
	require.NoError(t, rc.Del(ctx, key).Err())
	require.NoError(t, rc.XGroupCreateMkStream(ctx, key, streams.ReleaseControllerWorkerMaxJobSizeTold, "0").Err())
	consumer := redisadapter.NewMaxJobSizeToldConsumer(rc, deps, slog.Default())
	consumer.SetComponent("release-controller")
	ended := make(chan error, 1)
	go func() { ended <- consumer.Start(ctx) }()
	defer func() {
		cancel()
		assert.NoError(t, <-ended)
		rc.Del(context.Background(), key)
	}()

	at := time.Date(2026, 12, 30, 9, 0, 0, 0, time.UTC)
	tell := func(tenant string, toldAt time.Time, most pkg_model.MaxJobSizes) {
		t.Helper()
		fields, err := pkgevents.MaxJobSizeToldFields(uuid.NewString(), tenant, "execution-controller", toldAt,
			pkgevents.MaxJobSizeTold{ToldAt: toldAt, MaxJobSizes: most})
		require.NoError(t, err)
		require.NoError(t, rc.XAdd(ctx, &goredis.XAddArgs{Stream: key, Values: fields}).Err())
	}
	keeps := func(tenant string, want pkg_model.MaxJobSizes) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, known, err := deps.NewUoW().MaxJobSizeRepo().Get(ctx, tenant)
			assert.NoError(c, err)
			assert.True(c, known)
			assert.Equal(c, want, got)
		}, 10*time.Second, 50*time.Millisecond)
	}
	small := pkg_model.MaxJobSizes{Default: pkg_model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000}}
	raised := pkg_model.MaxJobSizes{Default: small.Default, Projects: map[string]pkg_model.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}

	tell("acme", at, small)
	tell("globex", at, small)
	keeps("acme", small)
	keeps("globex", small)

	tell("acme", at.Add(time.Second), raised)
	tell("acme", at.Add(-time.Second), small)
	tell("last", at, small)
	keeps("last", small)
	keeps("acme", raised)
	keeps("globex", small)
}
