//go:build integration

package workergrpc_test

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/quotas"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/objectstore"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// withQuotas holds each tenant to def, or to its own quota in own.
func withQuotas(def model.TenantQuota, own map[string]model.TenantQuota) workergrpc.Option {
	option, _ := countedQuotas(def, own)
	return option
}

// countedQuotas is withQuotas, with the metrics that count what each
// tenant's quota let through and how long it waited.
func countedQuotas(def model.TenantQuota, own map[string]model.TenantQuota) (workergrpc.Option, *fakes.FakeQuotaMetrics) {
	metrics := fakes.NewFakeQuotaMetrics()
	return workergrpc.WithQuotas(quotas.New(model.NewTenantQuotas(def, own), metrics)), metrics
}

// waitingForItsRate waits until tenant's deliveries have been let through
// more than one file chunk, which at a rate of one chunk a second means
// they are waiting for that rate.
func waitingForItsRate(t *testing.T, metrics *fakes.FakeQuotaMetrics, tenant string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return metrics.FileBytesOf(tenant, quotas.DirectionDeliver) > workerprotocol.FileChunkBytes
	}, 10*time.Second, 5*time.Millisecond, "%s's delivery reaches its rate", tenant)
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

	holdCtx, release := context.WithTimeout(context.Background(), 30*time.Second)
	defer release()
	hold, err := defaultClient.Fetch(holdCtx, &workerv1.FetchRequest{Attempt: held.ID().String(), File: "parse-cache"})
	require.NoError(t, err)
	first, err := hold.Recv()
	require.NoError(t, err)
	require.NotNil(t, first.GetHeader(), "the held fetch took the default tenant's one stream")

	waiting := make(chan []byte, 1)
	waitingCtx, cancelWaiting := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelWaiting()
	go func() {
		data, err := fetchAll(waitingCtx, defaultClient, held.ID().String(), "parse-cache")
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

// The default tenant's worker holds its one file stream open, on a fetch it
// stops reading: its delivery of the manifest waits for the stream, while
// globex's worker delivers its own manifest at once. Once the held fetch
// ends, the waiting delivery is stored.
func TestOneTenantsFullStreamsHoldNoOtherTenantsDeliveriesBack(t *testing.T) {
	oneStream := unlimited
	oneStream.FileStreams = 1
	h, mem, _ := startFilesWith(t, nil, withQuotas(oneStream, nil))
	defaultClient := h.dial(t, h.register(t, "worker"))
	globexClient := h.dial(t, h.registerAs(t, "globex", "worker"))
	held, globex := assignWithFiles(t, h.db), assignWithFilesOf(t, h.db, "globex")
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)
	// 48 MiB, more than gRPC's flow control lets the server send ahead, so
	// the held fetch cannot end while the test reads none of it.
	require.NoError(t, mem.Put(context.Background(), ref, bytes.Repeat([]byte("p"), 48<<20), "application/octet-stream"))

	holdCtx, release := context.WithTimeout(context.Background(), 30*time.Second)
	defer release()
	hold, err := defaultClient.Fetch(holdCtx, &workerv1.FetchRequest{Attempt: held.ID().String(), File: "parse-cache"})
	require.NoError(t, err)
	first, err := hold.Recv()
	require.NoError(t, err)
	require.NotNil(t, first.GetHeader(), "the held fetch took the default tenant's one stream")

	waiting := make(chan error, 1)
	waitingCtx, cancelWaiting := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelWaiting()
	go func() { waiting <- deliverFile(waitingCtx, defaultClient, manifestOf(held), []byte(`{"nodes": {}}`)) }()
	select {
	case err := <-waiting:
		t.Fatalf("the default tenant's delivery did not wait for its stream: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, deliverFile(ctx, globexClient, manifestOf(globex), []byte(`{"nodes": {}}`)),
		"globex's delivery does not wait for the default tenant's stream")

	release()
	select {
	case err := <-waiting:
		require.NoError(t, err, "the waiting delivery is stored once the stream is free")
	case <-time.After(10 * time.Second):
		t.Fatal("the default tenant's waiting delivery was never stored")
	}
}

// manifestOf is the first chunk of a delivery of d's manifest, with its
// stamp.
func manifestOf(d *model.Deployment) *workerv1.FileChunk {
	return &workerv1.FileChunk{Attempt: d.ID().String(), Kind: workerprotocol.FileKindOutput, File: "manifest",
		Stamps: []*workerv1.FileStamp{{Stamp: fakeStamp("manifest")}}}
}

// logOf is the first chunk of a delivery of d's log.
func logOf(d *model.Deployment) *workerv1.FileChunk {
	return &workerv1.FileChunk{Attempt: d.ID().String(), Kind: workerprotocol.FileKindLog}
}

// deliverFile delivers data after the chunk first, in chunks of
// workerprotocol.FileChunkBytes, from a goroutine of its own: it returns an
// error for a refusal or a broken call, and fails no test.
func deliverFile(ctx context.Context, client workerv1.WorkerConnectionClient, first *workerv1.FileChunk, data []byte) error {
	up, err := client.Deliver(ctx)
	if err != nil {
		return err
	}
	if err := up.Send(first); err != nil {
		return err
	}
	for len(data) > 0 {
		n := min(len(data), workerprotocol.FileChunkBytes)
		if err := up.Send(&workerv1.FileChunk{Data: data[:n]}); err != nil {
			return err
		}
		data = data[n:]
	}
	stored, err := up.CloseAndRecv()
	if err != nil {
		return err
	}
	if stored.GetRefused() != "" {
		return errors.New(stored.GetRefused())
	}
	return nil
}

// The default tenant's delivery of 3 MiB, an output, a log or an archive, at
// a file rate of 1 MiB a second, waits two seconds for its rate, while
// globex's delivery of its own, started while the default tenant's waits,
// ends at once. Each byte delivered is let through, and counted, once.
func TestATenantsDeliveriesAboveItsRateWaitWhileAnotherTenantsDoNot(t *testing.T) {
	slow := unlimited
	slow.FileBytesPerSecond = workerprotocol.FileChunkBytes
	type delivery struct {
		first *workerv1.FileChunk
		data  []byte
	}
	plain := bytes.Repeat([]byte("d"), 3*workerprotocol.FileChunkBytes)
	cases := []struct {
		name  string
		start func(t *testing.T, quota workergrpc.Option) (h *harness, loud, quiet delivery)
	}{
		{"an output", func(t *testing.T, quota workergrpc.Option) (*harness, delivery, delivery) {
			h, _, _ := startFilesWith(t, nil, quota)
			return h, delivery{manifestOf(assignWithFiles(t, h.db)), plain}, delivery{manifestOf(assignWithFilesOf(t, h.db, "globex")), plain}
		}},
		{"a log", func(t *testing.T, quota workergrpc.Option) (*harness, delivery, delivery) {
			h, _, _ := startWork(t, quota)
			return h, delivery{logOf(assignToWorker(t, h.db)), plain}, delivery{logOf(assignToWorkerOf(t, h.db, "globex")), plain}
		}},
		{"an archive", func(t *testing.T, quota workergrpc.Option) (*harness, delivery, delivery) {
			h, _, _ := startFilesWith(t, nil, quota)
			archive := archiveOf(t, "big.sql", 3*workerprotocol.FileChunkBytes)
			return h, delivery{compiledCodeOf(assignWithFiles(t, h.db), "big.sql"), archive},
				delivery{compiledCodeOf(assignWithFilesOf(t, h.db, "globex"), "big.sql"), archive}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			quota, metrics := countedQuotas(unlimited, map[string]model.TenantQuota{"default": slow})
			h, loud, quiet := c.start(t, quota)
			defaultClient := h.dial(t, h.register(t, "worker"))
			globexClient := h.dial(t, h.registerAs(t, "globex", "worker"))

			type delivered struct {
				took time.Duration
				err  error
			}
			timed := func(client workerv1.WorkerConnectionClient, d delivery) delivered {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				start := time.Now()
				err := deliverFile(ctx, client, d.first, d.data)
				return delivered{took: time.Since(start), err: err}
			}
			loudDone := make(chan delivered, 1)
			go func() { loudDone <- timed(defaultClient, loud) }()
			waitingForItsRate(t, metrics, "default")
			got := timed(globexClient, quiet)
			require.NoError(t, got.err)
			assert.Less(t, got.took, time.Second, "globex's delivery does not wait for the default tenant's rate")
			select {
			case <-loudDone:
				t.Fatal("the default tenant's delivery ended before globex's, so it never waited for its rate")
			default:
			}

			got = <-loudDone
			require.NoError(t, got.err, "the default tenant's delivery is stored once its rate lets it move")
			assert.GreaterOrEqual(t, got.took, 1800*time.Millisecond,
				"the default tenant's second and third MiB each wait a second for its rate of 1 MiB a second")
			for tenant, d := range map[string]delivery{"default": loud, "globex": quiet} {
				assert.InDelta(t, len(d.data), metrics.FileBytesOf(tenant, quotas.DirectionDeliver), 0,
					"each byte %s delivered is let through once", tenant)
			}
		})
	}
}

// compiledCodeOf is the first chunk of a delivery of d's compiled code, an
// archive kept in a folder, with the stamp of its one member.
func compiledCodeOf(d *model.Deployment, member string) *workerv1.FileChunk {
	return &workerv1.FileChunk{Attempt: d.ID().String(), Kind: workerprotocol.FileKindOutput, File: "compiled-code",
		Stamps: []*workerv1.FileStamp{{Member: member, Stamp: fakeStamp(member)}}}
}

// archiveOf is a tar archive of one member of size bytes.
func archiveOf(t *testing.T, member string, size int) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: member, Mode: 0o644, Size: int64(size), Typeflag: tar.TypeReg}))
	_, err := tw.Write(bytes.Repeat([]byte("c"), size))
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	return buf.Bytes()
}

// The default tenant's archive of one 60 MiB member, at a file rate of 1 MiB
// a second, waits for its rate before its member takes any of the memory
// archives are held in, so globex's archive, delivered meanwhile, is stored
// at once rather than after the default tenant's minute.
func TestATenantWaitingForItsFileRateHoldsNoOtherTenantsArchivesBack(t *testing.T) {
	slow := unlimited
	slow.FileBytesPerSecond = workerprotocol.FileChunkBytes
	quota, metrics := countedQuotas(unlimited, map[string]model.TenantQuota{"default": slow})
	h, mem, _ := startFilesWith(t, nil, quota)
	defaultClient := h.dial(t, h.register(t, "worker"))
	globexClient := h.dial(t, h.registerAs(t, "globex", "worker"))
	loud, quiet := assignWithFiles(t, h.db), assignWithFilesOf(t, h.db, "globex")
	big, small := archiveOf(t, "big.sql", 60<<20), archiveOf(t, "small.sql", 8<<20)

	loudCtx, stopLoud := context.WithCancel(context.Background())
	defer stopLoud()
	go func() { _ = deliverFile(loudCtx, defaultClient, compiledCodeOf(loud, "big.sql"), big) }()
	waitingForItsRate(t, metrics, "default")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, deliverFile(ctx, globexClient, compiledCodeOf(quiet, "small.sql"), small),
		"globex's archive is not kept waiting by the default tenant's, which waits for its rate")
	ref, err := objectstore.ParseRef(compiledCodeAt + "small.sql")
	require.NoError(t, err)
	_, err = mem.Stat(context.Background(), ref)
	assert.NoError(t, err, "globex's member is stored")
}

// The default tenant's fetch of a 3 MiB parse cache, at a file rate of 1 MiB
// a second, waits two seconds for its rate, while globex's fetch of its own
// parse cache, started while the default tenant's runs, ends at once.
func TestATenantsFilesAboveItsRateWaitWhileAnotherTenantsDoNot(t *testing.T) {
	slow := unlimited
	slow.FileBytesPerSecond = workerprotocol.FileChunkBytes
	h, mem, _ := startFilesWith(t, nil, withQuotas(unlimited, map[string]model.TenantQuota{"default": slow}))
	defaultClient := h.dial(t, h.register(t, "worker"))
	globexClient := h.dial(t, h.registerAs(t, "globex", "worker"))
	loud, quiet := assignWithFiles(t, h.db), assignWithFilesOf(t, h.db, "globex")
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)
	require.NoError(t, mem.Put(context.Background(), ref, bytes.Repeat([]byte("p"), 3*workerprotocol.FileChunkBytes), "application/octet-stream"))

	type fetched struct {
		took time.Duration
		size int
		err  error
	}
	timed := func(client workerv1.WorkerConnectionClient, d *model.Deployment) fetched {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		start := time.Now()
		data, err := fetchAll(ctx, client, d.ID().String(), "parse-cache")
		return fetched{took: time.Since(start), size: len(data), err: err}
	}
	loudDone := make(chan fetched, 1)
	go func() { loudDone <- timed(defaultClient, loud) }()
	time.Sleep(100 * time.Millisecond)
	got := timed(globexClient, quiet)
	require.NoError(t, got.err)
	assert.Equal(t, 3*workerprotocol.FileChunkBytes, got.size)
	assert.Less(t, got.took, time.Second, "globex's fetch does not wait for the default tenant's rate")
	select {
	case <-loudDone:
		t.Fatal("the default tenant's fetch ended before globex's, so it never waited for its rate")
	default:
	}

	got = <-loudDone
	require.NoError(t, got.err)
	assert.Equal(t, 3*workerprotocol.FileChunkBytes, got.size, "every byte of the parse cache is fetched")
	assert.GreaterOrEqual(t, got.took, 1800*time.Millisecond,
		"the default tenant's second and third MiB each wait a second for its rate of 1 MiB a second")
}

// The default tenant's containers' live output above its rate waits for it,
// while globex's, sent while the default tenant's waits, lands in the live
// buffer at once.
func TestATenantsOutputAboveItsRateWaitsWhileAnotherTenantsDoesNot(t *testing.T) {
	slow := unlimited
	slow.OutputBytesPerSecond = 64 << 10
	h, buffer := startOutput(t, withQuotas(unlimited, map[string]model.TenantQuota{"default": slow}))
	loud := assignToWorker(t, h.db)
	quiet := assignToWorkerOf(t, h.db, "globex")
	defaultClient := h.dial(t, h.register(t, "worker"))
	globexClient := h.dial(t, h.registerAs(t, "globex", "worker"))

	type sent struct {
		took time.Duration
		err  error
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	loudDone := make(chan sent, 1)
	go func() {
		start := time.Now()
		err := sendOutput(ctx, defaultClient, loud, 192<<10)
		loudDone <- sent{took: time.Since(start), err: err}
	}()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	require.NoError(t, sendOutput(ctx, globexClient, quiet, 128<<10))
	assert.Less(t, time.Since(start), 900*time.Millisecond, "globex's output does not wait for the default tenant's rate")
	select {
	case <-loudDone:
		t.Fatal("the default tenant's output ended before globex's, so it never waited for its rate")
	default:
	}
	got := <-loudDone
	require.NoError(t, got.err)
	assert.GreaterOrEqual(t, got.took, 1800*time.Millisecond,
		"the default tenant's second and third 64 KiB each wait a second for its rate of 64 KiB a second")

	for d, want := range map[*model.Deployment]int{loud: 192 << 10, quiet: 128 << 10} {
		entries, err := buffer.Read(context.Background(), d.ID(), "", 0)
		require.NoError(t, err)
		printed := 0
		for _, e := range entries {
			printed += len(e.Data)
		}
		assert.Equal(t, want, printed, "every byte of the output lands in the live buffer")
	}
}

// sendOutput sends n bytes of a container's live output for d, from a
// goroutine of its own: it returns an error for a refusal or a broken call,
// and fails no test.
func sendOutput(ctx context.Context, client workerv1.WorkerConnectionClient, d *model.Deployment, n int) error {
	call, err := client.Output(ctx)
	if err != nil {
		return err
	}
	if err := call.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: "dbt-job", StartedAt: timestamppb.Now()}); err != nil {
		return err
	}
	answer, err := call.Recv()
	if err != nil {
		return err
	}
	if answer.GetRefused() != "" {
		return errors.New(answer.GetRefused())
	}
	chunk := bytes.Repeat([]byte("o"), workerprotocol.OutputChunkBytes)
	for offset := 0; offset < n; offset += len(chunk) {
		if err := call.Send(&workerv1.OutputChunk{Offset: uint64(offset), Data: chunk}); err != nil { //nolint:gosec // G115: small offsets.
			return err
		}
	}
	if err := call.CloseSend(); err != nil {
		return err
	}
	if _, err := call.Recv(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("the output call ended with %v, not its end", err)
	}
	return nil
}
