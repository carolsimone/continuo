//go:build integration

package workergrpc_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/objectstore"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// The tests of this file give the tenant default and the tenant globex each a
// worker named worker, so a check that compared the worker's name alone would
// let globex's worker act on the default tenant's attempts.

// globex's worker is sent none of the default tenant's intents: the Run, the
// Stop, the Claim and the StopRun of the default tenant's attempts reach the
// default tenant's worker only.
func TestAnotherTenantsWorkerIsSentNoneOfItsIntents(t *testing.T) {
	h, _, _ := startWork(t)
	defaultCert := h.register(t, "worker")
	globexCert := h.registerAs(t, "globex", "worker")
	stopped, claimed, runOf := assignToWorker(t, h.db), assignToWorker(t, h.db), assignToWorker(t, h.db)
	id := domain.Identity{TenantID: "default", WorkerID: "worker"}
	repo := postgres.NewWorkerIntentRepository(h.db)
	ctx := context.Background()
	require.NoError(t, repo.AddStop(ctx, id, stopped.ID()))
	require.NoError(t, repo.AddClaim(ctx, id, claimed.ID()))
	require.NoError(t, repo.AddStopRun(ctx, id, uuid.New(), []uuid.UUID{runOf.ID()}))

	globex, cancelGlobex := connect(t, h, globexCert, 0)
	defer cancelGlobex()
	globexIntents := pumpIntents(globex)
	stream, cancel := connect(t, h, defaultCert, 0)
	defer cancel()

	var kinds []string
	for range 6 {
		in := recvIntent(t, stream)
		switch {
		case in.GetRun() != nil:
			kinds = append(kinds, "run")
		case in.GetStop() != nil:
			kinds = append(kinds, "stop")
		case in.GetClaim() != nil:
			kinds = append(kinds, "claim")
		case in.GetStopRun() != nil:
			kinds = append(kinds, "stop_run")
		}
	}
	assert.Equal(t, []string{"run", "run", "run", "stop", "claim", "stop_run"}, kinds)
	h.sessions.WakeAll()
	assert.Nil(t, nextIntent(globexIntents, time.Second), "globex's worker is sent no intent of the default tenant")
}

// globex's worker cannot report one of the default tenant's attempts: its
// progress and its exit record leave the attempt as the default tenant's
// worker left it, and do not move globex's "done up to".
func TestAnotherTenantsWorkerCannotReportAnAttempt(t *testing.T) {
	h, _, _ := startWork(t)
	defaultCert := h.register(t, "worker")
	globexCert := h.registerAs(t, "globex", "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, defaultCert, 0)
	defer cancel()
	require.NotNil(t, recvIntent(t, stream).GetRun())
	require.NoError(t, stream.Send(progress(d.ID().String(), 1, 1)))

	globex, cancelGlobex := connect(t, h, globexCert, 0)
	defer cancelGlobex()
	running := progress(d.ID().String(), 1, 7)
	running.GetProgress().Running = &workerv1.ContainerRunning{Container: "dbt-job", Main: true}
	require.NoError(t, globex.Send(running))
	require.NoError(t, globex.Send(exit(d.ID().String(), "sha256:globex", 1)))
	recvExitStored(t, globex)

	var row struct {
		Status     string  `db:"status"`
		ExitDigest *string `db:"exit_digest"`
	}
	require.NoError(t, h.db.Get(&row, `SELECT status, exit_digest FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "starting", row.Status, "globex's progress does not start the default tenant's attempt")
	assert.Nil(t, row.ExitDigest, "globex's exit record is not stored")
	var globexDone int64
	require.NoError(t, h.db.Get(&globexDone, `SELECT done_up_to FROM worker_connections WHERE tenant_id = 'globex' AND worker_id = 'worker'`))
	assert.Zero(t, globexDone)

	// The default tenant's own worker still settles it.
	require.NoError(t, stream.Send(exit(d.ID().String(), "sha256:default", 0)))
	recvExitStored(t, stream)
	require.NoError(t, h.db.Get(&row, `SELECT status, exit_digest FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "done", row.Status)
}

// globex's worker's snapshot cannot end one of the default tenant's
// attempts: its "snapshot done" leaves out the attempt, which the default
// tenant's worker holds, and the attempt stays accepted.
func TestAnotherTenantsSnapshotLeavesAnAttemptAccepted(t *testing.T) {
	h, _, _ := startWork(t)
	defaultCert := h.register(t, "worker")
	globexCert := h.registerAs(t, "globex", "worker")
	d := assignToWorker(t, h.db)
	stream, cancel := connect(t, h, defaultCert, 0)
	defer cancel()
	require.NotNil(t, recvIntent(t, stream).GetRun())
	require.NoError(t, stream.Send(progress(d.ID().String(), 1, 1)))
	require.Eventually(t, func() bool {
		var accepted bool
		err := h.db.Get(&accepted, `SELECT deployed_at IS NOT NULL FROM deployments WHERE id = $1`, d.ID())
		return err == nil && accepted
	}, 5*time.Second, 20*time.Millisecond, "the default tenant's worker accepted its attempt")

	globex, cancelGlobex := connect(t, h, globexCert, 0)
	defer cancelGlobex()
	// An exit record of nothing makes globex's stream answer, so its
	// "snapshot done", sent before it, has been handled.
	require.NoError(t, globex.Send(exit(uuid.NewString(), "sha256:none", 0)))
	recvExitStored(t, globex)

	var row struct {
		Status  string  `db:"status"`
		Outcome *string `db:"outcome"`
	}
	require.NoError(t, h.db.Get(&row, `SELECT status, outcome FROM deployments WHERE id = $1`, d.ID()))
	assert.Equal(t, "starting", row.Status, "the attempt is not failed as job_missing")
	assert.Nil(t, row.Outcome)
}

// globex's worker cannot fetch an input of one of the default tenant's
// attempts, nor deliver an output or a log for it.
func TestAnotherTenantsWorkerCannotMoveAnAttemptsFiles(t *testing.T) {
	h, mem := startFiles(t)
	h.register(t, "worker")
	globexCert := h.registerAs(t, "globex", "worker")
	d := assignWithFiles(t, h.db)
	ref, err := objectstore.ParseRef(parseCacheAt)
	require.NoError(t, err)
	require.NoError(t, mem.Put(context.Background(), ref, []byte("cache"), "application/octet-stream"))
	client := h.dial(t, globexCert)

	header, data := fetch(t, client, d.ID().String(), "parse-cache", "")
	assert.NotEmpty(t, header.GetRefused(), "globex's worker fetches no input of the default tenant")
	assert.Empty(t, data)

	before := len(mem.Puts())
	for _, kind := range []string{workerprotocol.FileKindOutput, "log"} {
		up, err := client.Deliver(context.Background())
		require.NoError(t, err)
		require.NoError(t, up.Send(&workerv1.FileChunk{Attempt: d.ID().String(), Kind: kind, File: "manifest",
			Stamps: []*workerv1.FileStamp{{Stamp: fakeStamp("manifest")}}, Data: []byte(`{"nodes": {}}`)}))
		stored, err := up.CloseAndRecv()
		require.NoError(t, err)
		assert.NotEmpty(t, stored.GetRefused(), "globex's worker delivers no %s of the default tenant", kind)
	}
	assert.Len(t, mem.Puts(), before, "nothing is stored")
	_, err = mem.Stat(context.Background(), mustRef(t, manifestAt))
	assert.ErrorIs(t, err, objectstore.ErrNotFound, "no manifest is written")
}

func mustRef(t *testing.T, uri string) objectstore.Ref {
	t.Helper()
	ref, err := objectstore.ParseRef(uri)
	require.NoError(t, err)
	return ref
}

// globex's worker cannot write the live output of one of the default
// tenant's attempts: the call is refused and the attempt's live buffer takes
// none of it.
func TestAnotherTenantsWorkerCannotWriteAnAttemptsOutput(t *testing.T) {
	h, buffer := startOutput(t)
	d := assignToWorker(t, h.db)
	globex := h.registerAs(t, "globex", "worker")
	ctx := context.Background()

	call, err := h.dial(t, globex).Output(ctx)
	require.NoError(t, err)
	require.NoError(t, call.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: "dbt-job", StartedAt: timestamppb.Now()}))
	answer, err := call.Recv()
	require.NoError(t, err)
	assert.NotEmpty(t, answer.GetRefused(), "globex's worker writes no output of the default tenant's attempt")
	_, err = call.Recv()
	assert.ErrorIs(t, err, io.EOF, "the port ends a refused call")

	entries, err := buffer.Read(ctx, d.ID(), "", 0)
	require.NoError(t, err)
	assert.Empty(t, entries)
}
