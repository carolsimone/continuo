//go:build integration

package workergrpc_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerfiles"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	parseCacheAt   = "s3://continuo/tenants/default/projects/sales/parse-cache/sha256-4be1/partial_parse.msgpack"
	manifestAt     = "s3://continuo/tenants/default/projects/sales/r42/manifest.json"
	compiledCodeAt = "s3://continuo/tenants/default/projects/sales/r42/compiled/"
)

// startFiles serves the worker port with the workers' files kept in a
// memory store.
func startFiles(t testing.TB) (*harness, *objectstoretest.Memory) {
	t.Helper()
	h, mem, _ := startFilesWith(t, nil)
	return h, mem
}

// replacing is a file store whose Open replaces the file it opens once it
// opened it, as a compile leg that stores the file again at that moment does.
type replacing struct {
	ports.FileStore
	mem  *objectstoretest.Memory
	once bool
}

func (r *replacing) Open(ctx context.Context, location string) (io.ReadCloser, error) {
	body, err := r.FileStore.Open(ctx, location)
	if err == nil && !r.once {
		r.once = true
		ref, _ := objectstore.ParseRef(location)
		_ = r.mem.Put(ctx, ref, []byte("a newer file of another size"), "application/octet-stream")
	}
	return body, err
}

// startFilesWith is startFiles, the store wrapped by wrap when it is set.
func startFilesWith(t testing.TB, wrap func(ports.FileStore, *objectstoretest.Memory) ports.FileStore,
	extra ...workergrpc.Option) (*harness, *objectstoretest.Memory, ports.FileStore) {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mem := objectstoretest.NewMemory("continuo")
	var store ports.FileStore = s3adapter.NewFileStore(mem)
	if wrap != nil {
		store = wrap(store, mem)
	}
	files := workerfiles.New(workerfiles.Deps{
		NewUoW: func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, quiet) },
		Store:  store, Logger: quiet,
	})
	signal := wakeSignal{ch: make(chan struct{}, 1)}
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0",
		[]workerconn.Option{workerconn.WithIntents(postgres.NewWorkerIntentSender(db), signal)},
		append([]workergrpc.Option{workergrpc.WithFiles(files)}, extra...))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = h.sessions.Run(ctx) }()
	h.wake = signal
	return h, mem, store
}

// assignWithFiles stores an attempt of the tenant default handed to its
// worker, whose Run's recipe names the parse cache as an input, and the
// manifest and an archive of compiled code, kept in a folder, as outputs.
func assignWithFiles(t testing.TB, db *sqlx.DB) *model.Deployment {
	t.Helper()
	return assignWithFilesOf(t, db, "default")
}

// assignWithFilesOf is assignWithFiles for tenant's worker, named worker.
func assignWithFilesOf(t testing.TB, db *sqlx.DB, tenant string) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, slog.Default())
	d := model.NewDeployment(command.DeployTask{TenantID: tenant, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1"}, nil, time.Now())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
	plan := domain.RunPlan{Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask,
		StartTimeoutSeconds: 900, DeadlineSeconds: 4500}, Scratch: []string{"parse-cache", "out"},
		Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/sales@sha256:aa", Profile: recipe.ProfileBase}},
		Inputs: []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true,
			CacheKey: "parse-cache/sales/v1"}},
		Outputs: []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json", StampName: recipe.StampName{Release: "r42", Path: "sales/manifest.json"}},
			{ID: "compiled-code", Scratch: "out", Name: "compiled-code.tar", Archive: true, StampName: recipe.StampName{Release: "r42", Path: "sales/compiled"}}}},
		Files: map[string]domain.FilePlace{"parse-cache": {Location: parseCacheAt}, "manifest": {Location: manifestAt, Output: true},
			"compiled-code": {Location: compiledCodeAt, Output: true, Folder: true}}}
	require.NoError(t, plan.Check())
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddRun(ctx, domain.RunIntent{
		Identity: domain.Identity{TenantID: tenant, WorkerID: "worker"}, Attempt: d.ID(), StartBy: *d.StartBy(),
		Recipe: plan.Recipe, Files: plan.Files,
	}))
	return d
}

// fetch asks for one input and returns the answer's header and its bytes.
func fetch(t testing.TB, client workerv1.WorkerConnectionClient, attempt, file, have string) (*workerv1.FetchHeader, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	down, err := client.Fetch(ctx, &workerv1.FetchRequest{Attempt: attempt, File: file, Have: have})
	require.NoError(t, err)
	first, err := down.Recv()
	require.NoError(t, err)
	var data []byte
	for {
		chunk, err := down.Recv()
		if errors.Is(err, io.EOF) {
			return first.GetHeader(), data
		}
		require.NoError(t, err)
		data = append(data, chunk.GetData()...)
	}
}

// A worker reads an input its Run's recipe names, by the recipe's id: the
// header names its version and size and the bytes follow in chunks; a copy at
// the stored version is answered unchanged, and a file no longer stored
// absent.
func TestTheWorkerFetchesAnInputItsRecipeNames(t *testing.T) {
	h, mem := startFiles(t)
	cert := h.register(t, "worker")
	d := assignWithFiles(t, h.db)
	client := h.dial(t, cert)
	body := strings.Repeat("p", 2*workerprotocol.FileChunkBytes+7)
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)

	header, _ := fetch(t, client, d.ID().String(), "parse-cache", "")
	assert.True(t, header.GetAbsent(), "no parse cache is stored yet")

	require.NoError(t, mem.Put(context.Background(), ref, []byte(body), "application/octet-stream",
		objectstore.WithMetadata(map[string]string{"continuo-stamp": "4be1stamp"})))
	header, data := fetch(t, client, d.ID().String(), "parse-cache", "")
	assert.NotEmpty(t, header.GetVersion())
	assert.Equal(t, uint64(len(body)), header.GetSize())
	assert.Equal(t, "4be1stamp", header.GetStamp(), "the stamp kept beside the file comes with it")
	assert.Equal(t, body, string(data))

	again, data := fetch(t, client, d.ID().String(), "parse-cache", header.GetVersion())
	assert.True(t, again.GetUnchanged())
	assert.Equal(t, "4be1stamp", again.GetStamp(), "and with an answer that the worker's copy is current")
	assert.Empty(t, data)

	require.NoError(t, mem.Delete(context.Background(), ref))
	gone, _ := fetch(t, client, d.ID().String(), "parse-cache", header.GetVersion())
	assert.True(t, gone.GetAbsent())
}

// A worker reads only the inputs the Run intents written for it name: a file
// the recipe does not name, an output, and another worker's attempt are
// refused.
func TestAWorkerFetchesOnlyTheInputsOfItsOwnRuns(t *testing.T) {
	h, mem := startFiles(t)
	cert := h.register(t, "worker")
	d := assignWithFiles(t, h.db)
	ref, _ := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, mem.Put(context.Background(), ref, []byte("cache"), "application/octet-stream"))

	for name, c := range map[string]struct {
		cert    func() *tls.Certificate
		attempt string
		file    string
	}{
		"a file the recipe does not name": {attempt: d.ID().String(), file: "overlay"},
		"an output":                       {attempt: d.ID().String(), file: "manifest"},
		"another worker's attempt":        {attempt: d.ID().String(), file: "parse-cache", cert: func() *tls.Certificate { return h.register(t, "worker-2") }},
		"no attempt id":                   {attempt: "fct_orders", file: "parse-cache"},
	} {
		t.Run(name, func(t *testing.T) {
			who := cert
			if c.cert != nil {
				who = c.cert()
			}
			header, data := fetch(t, h.dial(t, who), c.attempt, c.file, "")
			assert.NotEmpty(t, header.GetRefused())
			assert.Empty(t, data)
		})
	}
}

// A worker hands over an output its Run's recipe names: execution-controller
// writes it where it keeps it as the chunks arrive, and answers that place.
// An input, or a file the recipe does not name, is refused.
func TestTheWorkerDeliversAnOutputItsRecipeNames(t *testing.T) {
	h, mem := startFiles(t)
	cert := h.register(t, "worker")
	d := assignWithFiles(t, h.db)
	deliver := func(file string, chunks ...string) *workerv1.FileStored {
		up, err := h.dial(t, cert).Deliver(context.Background())
		require.NoError(t, err)
		for i, c := range chunks {
			chunk := &workerv1.FileChunk{Data: []byte(c)}
			if i == 0 {
				chunk.Attempt, chunk.Kind, chunk.File = d.ID().String(), workerprotocol.FileKindOutput, file
				chunk.Stamps = []*workerv1.FileStamp{{Stamp: fakeStamp(file)}}
			}
			if err := up.Send(chunk); err != nil {
				break
			}
		}
		stored, err := up.CloseAndRecv()
		require.NoError(t, err)
		return stored
	}

	stored := deliver("manifest", `{"nodes":`, ` {}}`)
	assert.Empty(t, stored.GetRefused())
	assert.Equal(t, manifestAt, stored.GetLocation())
	ref, _ := objectstore.ParseRef(manifestAt)
	got, err := mem.Get(context.Background(), ref, 1024)
	require.NoError(t, err)
	assert.Equal(t, `{"nodes": {}}`, string(got))
	v, err := mem.Stat(context.Background(), ref)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"continuo-stamp": fakeStamp("manifest")}, v.Metadata, "the worker's stamp is kept beside the output")

	assert.NotEmpty(t, deliver("parse-cache", "x").GetRefused(), "an input is no output")
	assert.NotEmpty(t, deliver("extras", "x").GetRefused(), "a file the recipe does not name")
}

// An output kept in a folder is a tar archive whose members execution-
// controller stores each as an object of its own in that folder, answering
// the folder; an archive it cannot keep member by member is refused.
func TestTheWorkerDeliversAnArchiveKeptInAFolder(t *testing.T) {
	h, mem := startFiles(t)
	cert := h.register(t, "worker")
	d := assignWithFiles(t, h.db)
	deliver := func(body []byte) *workerv1.FileStored {
		up, err := h.dial(t, cert).Deliver(context.Background())
		require.NoError(t, err)
		require.NoError(t, up.Send(&workerv1.FileChunk{Attempt: d.ID().String(), Kind: workerprotocol.FileKindOutput,
			File: "compiled-code", Data: body, Stamps: []*workerv1.FileStamp{
				{Member: "model.sales.fct_orders.sql", Stamp: fakeStamp("orders")}, {Member: "model.sales.scores.py", Stamp: fakeStamp("scores")}}}))
		stored, err := up.CloseAndRecv()
		require.NoError(t, err)
		return stored
	}
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	for name, text := range map[string]string{"model.sales.fct_orders.sql": "select 1", "model.sales.scores.py": "def model(dbt, s): ..."} {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(text)), Typeflag: tar.TypeReg}))
		_, err := tw.Write([]byte(text))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())

	stored := deliver(archive.Bytes())

	assert.Empty(t, stored.GetRefused())
	assert.Equal(t, compiledCodeAt, stored.GetLocation())
	for name, want := range map[string]string{"model.sales.fct_orders.sql": "select 1", "model.sales.scores.py": "def model(dbt, s): ..."} {
		ref, _ := objectstore.ParseRef(compiledCodeAt + name)
		got, err := mem.Get(context.Background(), ref, 1024)
		require.NoError(t, err, name)
		assert.Equal(t, want, string(got))
	}
	for name, stamp := range map[string]string{"model.sales.fct_orders.sql": fakeStamp("orders"), "model.sales.scores.py": fakeStamp("scores")} {
		ref, _ := objectstore.ParseRef(compiledCodeAt + name)
		v, err := mem.Stat(context.Background(), ref)
		require.NoError(t, err, name)
		assert.Equal(t, map[string]string{"continuo-stamp": stamp}, v.Metadata, "each member keeps its own stamp: %s", name)
	}

	var broken bytes.Buffer
	tw = tar.NewWriter(&broken)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "../escape.sql", Mode: 0o644, Size: 1, Typeflag: tar.TypeReg}))
	_, _ = tw.Write([]byte("x"))
	require.NoError(t, tw.Close())
	assert.Contains(t, deliver(broken.Bytes()).GetRefused(), "no plain file name")
}

// A file replaced between reading its version and opening it is never sent
// under the older version: the worker is told to fetch it again, and then
// gets the newer file with its own version.
func TestAFileReplacedWhileItIsOpenedIsFetchedAgain(t *testing.T) {
	h, mem, _ := startFilesWith(t, func(s ports.FileStore, m *objectstoretest.Memory) ports.FileStore {
		return &replacing{FileStore: s, mem: m}
	})
	cert := h.register(t, "worker")
	d := assignWithFiles(t, h.db)
	ref, _ := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, mem.Put(context.Background(), ref, []byte("first"), "application/octet-stream"))
	client := h.dial(t, cert)

	down, err := client.Fetch(context.Background(), &workerv1.FetchRequest{Attempt: d.ID().String(), File: "parse-cache"})
	require.NoError(t, err)
	_, err = down.Recv()
	require.Error(t, err, "the answer to a request whose file changed meanwhile is an error the worker retries")
	assert.Equal(t, codes.Unavailable, status.Code(err))

	header, data := fetch(t, client, d.ID().String(), "parse-cache", "")
	assert.Equal(t, "a newer file of another size", string(data))
	assert.Equal(t, uint64(len(data)), header.GetSize())
}

// A Run whose recipe names files reaches the worker with every input and
// output, by id, scratch folder, name, whether it is optional and its cache
// key, and never with where a file is stored.
func TestARunReachesTheWorkerWithTheFilesItsRecipeNames(t *testing.T) {
	h, _ := startFiles(t)
	cert := h.register(t, "worker")
	stream, cancel := connect(t, h, cert, 0)
	defer cancel()
	d := assignWithFiles(t, h.db)
	h.wake.ch <- struct{}{}

	in := recvIntent(t, stream)
	require.Equal(t, d.ID().String(), in.GetRun().GetAttempt())
	r := in.GetRun().GetRecipe()
	require.Len(t, r.GetInputs(), 1)
	assert.Equal(t, []any{"parse-cache", "parse-cache", "partial_parse.msgpack", true},
		[]any{r.GetInputs()[0].GetId(), r.GetInputs()[0].GetScratch(), r.GetInputs()[0].GetName(), r.GetInputs()[0].GetOptional()})
	require.Len(t, r.GetOutputs(), 2)
	assert.Equal(t, []any{"manifest", "out", "manifest.json", false},
		[]any{r.GetOutputs()[0].GetId(), r.GetOutputs()[0].GetScratch(), r.GetOutputs()[0].GetName(), r.GetOutputs()[0].GetOptional()})
	assert.Equal(t, "parse-cache/sales/v1", r.GetInputs()[0].GetCacheKey())
	assert.NotContains(t, in.String(), "s3://", "the worker never learns where a file is stored")
}

// An output's stamps may cross in several chunks before its first byte, and
// every member keeps its own; stamps sent after a byte of the file, more than
// workerprotocol.MaxStampBytes of them, or a value that is no stamp refuse
// the delivery.
func TestAnOutputsStampsCrossInTheChunksBeforeItsData(t *testing.T) {
	h, mem := startFiles(t)
	cert := h.register(t, "worker")
	d := assignWithFiles(t, h.db)
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	for name, text := range map[string]string{"model.sales.fct_orders.sql": "select 1", "model.sales.scores.py": "def model(dbt, s): ..."} {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(text)), Typeflag: tar.TypeReg}))
		_, err := tw.Write([]byte(text))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	deliver := func(chunks ...*workerv1.FileChunk) *workerv1.FileStored {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		up, err := h.dial(t, cert).Deliver(ctx)
		require.NoError(t, err)
		chunks[0].Attempt, chunks[0].Kind = d.ID().String(), workerprotocol.FileKindOutput
		if chunks[0].File == "" {
			chunks[0].File = "compiled-code"
		}
		for _, c := range chunks {
			if err := up.Send(c); err != nil {
				break // the server ended the call; its answer says why
			}
		}
		stored, err := up.CloseAndRecv()
		require.NoError(t, err)
		return stored
	}

	stored := deliver(
		&workerv1.FileChunk{Stamps: []*workerv1.FileStamp{{Member: "model.sales.fct_orders.sql", Stamp: fakeStamp("orders")}}},
		&workerv1.FileChunk{Stamps: []*workerv1.FileStamp{{Member: "model.sales.scores.py", Stamp: fakeStamp("scores")}}},
		&workerv1.FileChunk{Data: archive.Bytes()},
	)
	require.Empty(t, stored.GetRefused())
	for name, stamp := range map[string]string{"model.sales.fct_orders.sql": fakeStamp("orders"), "model.sales.scores.py": fakeStamp("scores")} {
		ref, _ := objectstore.ParseRef(compiledCodeAt + name)
		v, err := mem.Stat(context.Background(), ref)
		require.NoError(t, err, name)
		assert.Equal(t, map[string]string{"continuo-stamp": stamp}, v.Metadata, "each member keeps its own stamp: %s", name)
	}

	half := archive.Len() / 2
	late := deliver(
		&workerv1.FileChunk{Stamps: []*workerv1.FileStamp{{Member: "model.sales.fct_orders.sql", Stamp: fakeStamp("orders")}}},
		&workerv1.FileChunk{Data: archive.Bytes()[:half]},
		&workerv1.FileChunk{Data: archive.Bytes()[half:], Stamps: []*workerv1.FileStamp{{Member: "model.sales.scores.py", Stamp: fakeStamp("scores")}}},
	)
	assert.Contains(t, late.GetRefused(), "stamps after")

	big := strings.Repeat("m", 3<<20)
	var tooMany []*workerv1.FileChunk
	for range workerprotocol.MaxStampBytes/len(big) + 1 {
		tooMany = append(tooMany, &workerv1.FileChunk{Stamps: []*workerv1.FileStamp{{Member: big, Stamp: fakeStamp("big")}}})
	}
	assert.Contains(t, deliver(append(tooMany, &workerv1.FileChunk{Data: archive.Bytes()})...).GetRefused(), "stamps")

	notAStamp := deliver(
		&workerv1.FileChunk{Stamps: []*workerv1.FileStamp{{Member: "model.sales.fct_orders.sql", Stamp: "not-a-stamp"}}},
		&workerv1.FileChunk{Data: archive.Bytes()},
	)
	assert.Contains(t, notAStamp.GetRefused(), "is no stamp", "a stamp is 64 lowercase hex characters")

	// A refusal names a long member by its start, so it stays within a message.
	long := deliver(
		&workerv1.FileChunk{Stamps: []*workerv1.FileStamp{{Member: strings.Repeat("\x01", 3<<20), Stamp: "not-a-stamp"}}},
		&workerv1.FileChunk{Data: archive.Bytes()},
	)
	assert.Contains(t, long.GetRefused(), "is no stamp")
	assert.Less(t, len(long.GetRefused()), 1024)

	// Any refusal stays within a message, whatever it quotes.
	unnamed := deliver(&workerv1.FileChunk{File: strings.Repeat("\x01", 3<<20), Data: archive.Bytes()})
	assert.Contains(t, unnamed.GetRefused(), "names no file")
	assert.LessOrEqual(t, len(unnamed.GetRefused()), 4096+3)

	// A refusal cut short is still valid UTF-8, which a proto string must be,
	// whatever characters it quotes.
	nonASCII := deliver(&workerv1.FileChunk{File: strings.Repeat("€", 1<<20), Data: archive.Bytes()})
	assert.Contains(t, nonASCII.GetRefused(), "names no file")
	assert.True(t, utf8.ValidString(nonASCII.GetRefused()))

	// A fetch refusal stays within a message too.
	header, _ := fetch(t, h.dial(t, cert), strings.Repeat("\x01", 3<<20), "parse-cache", "")
	assert.Contains(t, header.GetRefused(), "is no attempt id")
	assert.LessOrEqual(t, len(header.GetRefused()), 4096+3)
}

// fakeStamp is a value of a stamp's shape, 64 lowercase hex characters, made
// from s; only the worker can make a stamp that matches a file.
func fakeStamp(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
