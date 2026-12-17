//go:build integration

package workergrpc_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/quotas"
	"github.com/carolsimone/continuo/pkg/objectstore"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// noQuotaMetrics is a QuotaMetrics that keeps nothing: these tests read what
// the quota does to the streams.
type noQuotaMetrics struct{}

func (noQuotaMetrics) FileBytes(string, string, int)        {}
func (noQuotaMetrics) OutputBytes(string, int)              {}
func (noQuotaMetrics) Waited(string, string, time.Duration) {}

// withQuotas holds each tenant to def, or to its own quota in own.
func withQuotas(def model.TenantQuota, own map[string]model.TenantQuota) workergrpc.Option {
	return workergrpc.WithQuotas(quotas.New(model.NewTenantQuotas(def, own), noQuotaMetrics{}))
}

// unlimited is a quota no test reaches but the one it sets.
var unlimited = model.TenantQuota{FileStreams: 64, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 1 << 30}

// The default tenant's worker holds its one file stream open, on a fetch of
// a large parse cache it stops reading: its next fetch waits for the stream,
// and is not refused, while globex's worker, whose worker is named worker
// too, fetches its own parse cache at once. Once the held fetch ends, the
// waiting one is served.
func TestOneTenantsFullStreamsHoldNoOtherTenantsFilesBack(t *testing.T) {
	oneStream := unlimited
	oneStream.FileStreams = 1
	h, mem, _ := startFilesWith(t, nil, withQuotas(oneStream, nil))
	defaultClient := h.dial(t, h.register(t, "worker"))
	globexClient := h.dial(t, h.registerAs(t, "globex", "worker"))
	held, globex := assignWithFiles(t, h.db), assignWithFilesOf(t, h.db, "globex")
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)
	require.NoError(t, mem.Put(context.Background(), ref, bytes.Repeat([]byte("p"), 48<<20), "application/octet-stream"))

	holdCtx, release := context.WithCancel(context.Background())
	defer release()
	hold, err := defaultClient.Fetch(holdCtx, &workerv1.FetchRequest{Attempt: held.ID().String(), File: "parse-cache"})
	require.NoError(t, err)
	first, err := hold.Recv()
	require.NoError(t, err)
	require.NotNil(t, first.GetHeader(), "the held fetch took the default tenant's one stream")

	waiting := make(chan []byte, 1)
	go func() {
		data, err := fetchAll(context.Background(), defaultClient, held.ID().String(), "parse-cache")
		if err == nil {
			waiting <- data
		}
	}()
	select {
	case <-waiting:
		t.Fatal("the default tenant's second fetch did not wait for its stream")
	case <-time.After(300 * time.Millisecond):
	}

	// A deadline, so a quota globex shared with the default tenant fails the
	// test rather than holding it until the held fetch ends.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := fetchAll(ctx, globexClient, globex.ID().String(), "parse-cache")
	require.NoError(t, err, "globex's fetch does not wait for the default tenant's stream")
	assert.Len(t, data, 48<<20, "globex fetched its parse cache while the default tenant's stream was held")

	release()
	select {
	case data := <-waiting:
		assert.Len(t, data, 48<<20, "the waiting fetch is served once the stream is free")
	case <-time.After(10 * time.Second):
		t.Fatal("the default tenant's waiting fetch was never served")
	}
}

// fetchAll fetches one input whole, from a goroutine of its own: it returns
// its bytes, or an error for a refusal or a broken call, and fails no test.
func fetchAll(ctx context.Context, client workerv1.WorkerConnectionClient, attempt, file string) ([]byte, error) {
	stream, err := client.Fetch(ctx, &workerv1.FetchRequest{Attempt: attempt, File: file})
	if err != nil {
		return nil, err
	}
	var data []byte
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return data, nil
		}
		if err != nil {
			return nil, err
		}
		if h := chunk.GetHeader(); h != nil && h.GetRefused() != "" {
			return nil, errors.New(h.GetRefused())
		}
		data = append(data, chunk.GetData()...)
	}
}

// The default tenant's containers' live output above its rate waits for it,
// while globex's, within its own rate, lands in the live buffer at once.
func TestATenantsOutputAboveItsRateWaitsWhileAnotherTenantsDoesNot(t *testing.T) {
	slow := unlimited
	slow.OutputBytesPerSecond = 64 << 10
	h, buffer := startOutput(t, withQuotas(unlimited, map[string]model.TenantQuota{"default": slow}))
	send := func(client workerv1.WorkerConnectionClient, d *model.Deployment, n int) time.Duration {
		t.Helper()
		start := time.Now()
		call, err := client.Output(context.Background())
		require.NoError(t, err)
		require.NoError(t, call.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: "dbt-job", StartedAt: timestamppb.Now()}))
		answer, err := call.Recv()
		require.NoError(t, err)
		require.Empty(t, answer.GetRefused())
		chunk := bytes.Repeat([]byte("o"), workerprotocol.OutputChunkBytes)
		for offset := 0; offset < n; offset += len(chunk) {
			require.NoError(t, call.Send(&workerv1.OutputChunk{Offset: uint64(offset), Data: chunk})) //nolint:gosec // G115: small offsets.
		}
		require.NoError(t, call.CloseSend())
		_, err = call.Recv()
		require.ErrorIs(t, err, io.EOF)
		return time.Since(start)
	}
	loud := assignToWorker(t, h.db)
	quiet := assignToWorkerOf(t, h.db, "globex")

	took := send(h.dial(t, h.register(t, "worker")), loud, 128<<10)
	assert.GreaterOrEqual(t, took, 900*time.Millisecond,
		"the default tenant's second 64 KiB waits a second for its rate of 64 KiB a second")
	took = send(h.dial(t, h.registerAs(t, "globex", "worker")), quiet, 128<<10)
	assert.Less(t, took, 900*time.Millisecond, "globex's output does not wait for the default tenant's rate")

	for _, d := range []*model.Deployment{loud, quiet} {
		entries, err := buffer.Read(context.Background(), d.ID(), "", 0)
		require.NoError(t, err)
		printed := 0
		for _, e := range entries {
			printed += len(e.Data)
		}
		assert.Equal(t, 128<<10, printed, "every byte of the output lands in the live buffer")
	}
}
