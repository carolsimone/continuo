package connector_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/foldercheck"
	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const gib = int64(1) << 30

// newFolderCheck runs the file folder check, of a 10 GiB limit, over folder
// until the test ends, measuring every 10 milliseconds, and waits for its
// first measure.
func newFolderCheck(t *testing.T, folder *filefoldertest.Fake) *foldercheck.Service {
	t.Helper()
	check := foldercheck.New(foldercheck.Config{Limit: 10 * gib, Every: 10 * time.Millisecond}, folder, nil, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); check.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, func() bool { return !check.Result().CheckedAt.IsZero() }, 5*time.Second, time.Millisecond, "the first measure")
	return check
}

// While the worker's file folder is full, the worker reports itself not
// ready, naming the check file_folder and how full the folder is, in its
// Hello; once the folder holds less than 75% it reports itself ready, and a
// folder that fills again is reported as soon as the check fails.
func TestAFullFileFolderMakesTheWorkerNotReady(t *testing.T) {
	folder := filefoldertest.NewFake()
	folder.Put("failed-logs/job-1/a-1/dbt-job.log", 9*gib)
	check := newFolderCheck(t, folder)
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithFileFolderCheck(check))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	hello := recvHello(t, s)
	assert.False(t, hello.Ready)
	assert.Equal(t, "file_folder", hello.FailedCheck)
	res := resultOf(hello.Results, pkgmodel.WorkerCheckFileFolder)
	assert.True(t, res.Failed())
	assert.Contains(t, res.Problem, "the file folder holds 9 GiB of its 10 GiB limit (90%), most in failed-logs")

	folder.Put("failed-logs/job-1/a-1/dbt-job.log", 7*gib)
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the folder with room again is reported")
	assert.True(t, c.Ready)
	assert.Empty(t, c.FailedCheck)

	folder.Put("failed-logs/job-1/a-1/dbt-job.log", 10*gib)
	c = nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the full folder is reported as soon as the check fails")
	assert.False(t, c.Ready)
	assert.Equal(t, "file_folder", c.FailedCheck)
}

// RunChecks from execution-controller measures the file folder again: a
// person on the worker page sees its new result.
func TestRunChecksMeasuresTheFileFolderAgain(t *testing.T) {
	folder := filefoldertest.NewFake()
	check := foldercheck.New(foldercheck.Config{Limit: 10 * gib, Every: time.Hour}, folder, nil, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); check.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, func() bool { return !check.Result().CheckedAt.IsZero() }, 5*time.Second, time.Millisecond, "the first measure")
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithFileFolderCheck(check))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	hello := recvHello(t, s)
	require.True(t, hello.Ready)
	before := resultOf(hello.Results, pkgmodel.WorkerCheckFileFolder).CheckedAt

	folder.Put("logs/a.log", 9*gib)
	s.incoming <- protocol.Incoming{RunChecks: true}
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the new measure is reported")
	res := resultOf(c.Results, pkgmodel.WorkerCheckFileFolder)
	assert.True(t, res.CheckedAt.After(before), "the folder was measured again")
	assert.Equal(t, "file_folder", c.FailedCheck)
}
