package foldercheck_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/service/foldercheck"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	gib   = int64(1) << 30
	limit = 10 * gib
	wait  = 5 * time.Second
)

// gauges keeps the last measure the check showed, as the worker's metrics
// do: the check's output, which the test reads.
type gauges struct {
	mu   sync.Mutex
	last filefolder.Use
}

var _ ports.FolderGauges = (*gauges)(nil)

func (g *gauges) FileFolder(u filefolder.Use) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.last = u
}

func (g *gauges) measure() filefolder.Use {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.last
}

// rig is the check over a file folder in memory of a 10 GiB limit, measured
// once an hour unless a test asks for a measure (RunAgain).
type rig struct {
	folder *filefoldertest.Fake
	gauges *gauges
	s      *foldercheck.Service
}

func newRig(t *testing.T, every time.Duration) rig {
	t.Helper()
	r := rig{folder: filefoldertest.NewFake(), gauges: &gauges{}}
	r.s = foldercheck.New(foldercheck.Config{Limit: limit, Every: every}, r.folder, r.gauges, slog.New(slog.DiscardHandler))
	return r
}

// run runs the check's loop until the test ends, and waits for its first
// measure.
func (r rig) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(wait):
			t.Error("the check did not stop once its context ended")
		}
	})
	r.changed(t, "the first measure")
}

// changed waits for the check to signal a change.
func (r rig) changed(t *testing.T, what string) {
	t.Helper()
	select {
	case <-r.s.Changed():
	case <-time.After(wait):
		t.Fatalf("no change signalled after %s", what)
	}
}

// measured asks for a measure and waits until the check took it.
func (r rig) measured(t *testing.T) checks.Result {
	t.Helper()
	r.s.RunAgain()
	r.changed(t, "a measure asked for")
	return r.s.Result()
}

// A worker whose folder is not measured yet is not ready: it cannot tell
// whether the folder has room.
func TestTheCheckFailsBeforeTheFirstMeasure(t *testing.T) {
	r := newRig(t, time.Hour)
	res := r.s.Result()
	assert.Equal(t, model.WorkerCheckFileFolder, res.Check)
	assert.True(t, res.Failed())
	assert.Equal(t, checks.NotCheckedYet, res.Problem)
	assert.True(t, res.CheckedAt.IsZero())
	require.Error(t, r.s.Problem())
}

// A folder with room passes at the first measure, with the time of the
// measure.
func TestAFolderWithRoomPasses(t *testing.T) {
	r := newRig(t, time.Hour)
	r.folder.Put("logs/a.log", gib)
	r.run(t)
	res := r.s.Result()
	assert.True(t, res.Passed)
	assert.False(t, res.CheckedAt.IsZero())
	assert.NoError(t, r.s.Problem())
}

// At 90% of its limit the check fails, naming how full the folder is and the
// part that holds the most.
func TestTheCheckFailsAtNinetyPercentNamingTheLargestPart(t *testing.T) {
	r := newRig(t, time.Hour)
	r.folder.Put("logs/a.log", 6*gib)
	r.folder.Put("cache/manifest", 3*gib)
	r.run(t)
	res := r.s.Result()
	assert.True(t, res.Failed())
	assert.Equal(t, "the file folder holds 9 GiB of its 10 GiB limit (90%), most in logs; the worker takes new Runs again once it holds less than 75%", res.Problem)
	assert.EqualError(t, r.s.Problem(), res.Problem)
	assert.Equal(t, "worker not ready, check file_folder failed: "+res.Problem, checks.RefusalText(res))
}

// A full folder keeps the check failed while it holds 75% or more, and it
// passes once the folder holds less.
func TestAFullFolderPassesAgainOnlyBelowSeventyFivePercent(t *testing.T) {
	r := newRig(t, time.Hour)
	r.folder.Put("outputs/a", 95*limit/100)
	r.run(t)
	require.True(t, r.s.Result().Failed())

	r.folder.Put("outputs/a", 80*limit/100)
	res := r.measured(t)
	assert.True(t, res.Failed(), "80% after a failure still fails")
	assert.Contains(t, res.Problem, "(80%), most in outputs")

	r.folder.Put("outputs/a", 75*limit/100-1)
	assert.True(t, r.measured(t).Passed, "below 75% the check passes")

	r.folder.Put("outputs/a", 80*limit/100)
	assert.True(t, r.measured(t).Passed, "80% on the way up passes")
}

// The check signals each change of its result, and each measure a person
// asked for, so the connector reports it; a measure that changes nothing
// signals nothing.
func TestTheCheckSignalsEachChangeOfResult(t *testing.T) {
	r := newRig(t, 20*time.Millisecond)
	r.folder.Put("logs/a.log", gib)
	r.run(t)

	measuredSince(t, r, r.s.Result().CheckedAt)
	select {
	case <-r.s.Changed():
		t.Fatal("measures that changed nothing signalled a change")
	default:
	}

	r.folder.Put("logs/b.log", 8*gib)
	r.changed(t, "the folder filled")
	assert.True(t, r.s.Result().Failed())
	r.folder.Delete("logs/b.log")
	r.changed(t, "the folder emptied")
	assert.True(t, r.s.Result().Passed)
}

// Each measure reaches the gauges, with the folder's limit; a file written in
// or removed from a part changes that part's bytes at the next measure.
func TestEachMeasureReachesTheGauges(t *testing.T) {
	r := newRig(t, 20*time.Millisecond)
	r.folder.Put("failed-logs/a.log", 1000)
	r.run(t)
	last := r.gauges.measure()
	assert.Equal(t, limit, last.Limit)
	assert.Equal(t, int64(1000), last.Bytes[filefolder.FailedLogs])

	r.folder.Put("buffers/b", 5000)
	require.Eventually(t, func() bool { return r.gauges.measure().Bytes[filefolder.Buffers] == 5000 }, wait, time.Millisecond)
	r.folder.Delete("failed-logs/a.log")
	require.Eventually(t, func() bool { return r.gauges.measure().Bytes[filefolder.FailedLogs] == 0 }, wait, time.Millisecond)
}

// A folder that cannot be measured fails the check, saying why, and the
// check judges the folder again once it can be measured.
func TestAFolderThatCannotBeMeasuredFailsTheCheck(t *testing.T) {
	r := newRig(t, time.Hour)
	r.folder.Fail(errors.New("read the file folder /worker-files: input/output error"))
	r.run(t)
	res := r.s.Result()
	assert.True(t, res.Failed())
	assert.Equal(t, "the file folder cannot be measured: read the file folder /worker-files: input/output error", res.Problem)

	r.folder.Fail(nil)
	assert.True(t, r.measured(t).Passed)
}

// A measure that fails while the folder is full leaves the folder full: the
// next measure at 80% still fails the check.
func TestAMeasureThatFailsLeavesAFullFolderFull(t *testing.T) {
	r := newRig(t, time.Hour)
	r.folder.Put("logs/a.log", 9*gib)
	r.run(t)
	r.folder.Fail(errors.New("input/output error"))
	require.Contains(t, r.measured(t).Problem, "cannot be measured")
	r.folder.Fail(nil)
	r.folder.Put("logs/a.log", 8*gib)
	assert.True(t, r.measured(t).Failed(), "80% after a full folder still fails")
}

// While the folder stays full, the check signals each change of its problem,
// how full the folder is or its largest part, so the worker page shows the
// folder as it is; a measure whose problem reads the same signals nothing.
func TestAFullFolderSignalsEachChangeOfItsProblem(t *testing.T) {
	r := newRig(t, 10*time.Millisecond)
	r.folder.Put("logs/a.log", share(95))
	r.run(t)
	first := r.s.Result()
	require.True(t, first.Failed())

	measuredSince(t, r, first.CheckedAt)
	select {
	case <-r.s.Changed():
		t.Fatal("a measure whose problem reads the same signalled a change")
	default:
	}

	r.folder.Put("outputs/b.tar", share(2))
	r.changed(t, "the folder holds 97%")
	assert.Contains(t, r.s.Result().Problem, "(97%), most in logs")
	r.folder.Put("outputs/b.tar", share(96))
	r.folder.Delete("logs/a.log")
	require.Eventually(t, func() bool { return strings.Contains(r.s.Result().Problem, "(96%), most in outputs") }, wait, time.Millisecond)
	r.changed(t, "the share and the largest part changed")
}

// share is the bytes that hold p percent of the limit, rounded up, so the
// check reads them as p%.
func share(p int64) int64 { return (p*limit + 99) / 100 }

// measuredSince waits until the check measured the folder twice after at.
func measuredSince(t *testing.T, r rig, at time.Time) {
	t.Helper()
	var last time.Time
	seen := 0
	require.Eventually(t, func() bool {
		if c := r.s.Result().CheckedAt; c.After(at) && c != last {
			last, seen = c, seen+1
		}
		return seen >= 2
	}, wait, time.Millisecond, "the folder is measured again")
}

// newRigWithCopies is newRig whose folder holds the copies of inputs the
// worker keeps, which the check gives back while the folder is full.
func newRigWithCopies(t *testing.T, every time.Duration) (rig, *filefoldertest.FakeCopies) {
	t.Helper()
	r := rig{folder: filefoldertest.NewFake(), gauges: &gauges{}}
	copies := filefoldertest.NewFakeCopies(r.folder)
	r.s = foldercheck.New(foldercheck.Config{Limit: limit, Every: every}, r.folder, r.gauges, slog.New(slog.DiscardHandler),
		foldercheck.WithKeptCopies(copies))
	return r, copies
}

// While the folder is full, the check gives back the copies of inputs the
// worker keeps, the ones used longest ago first, until the folder would hold
// less than 75%, and measures again at once: copies the cache keeps never
// hold the worker from work, since a worker that takes no new Run writes no
// copy that would make the cache drop one.
func TestAFullFolderGivesBackItsCopiesUntilItHasRoom(t *testing.T) {
	r, copies := newRigWithCopies(t, time.Hour)
	copies.Keep("parse-cache-a", 2*gib)
	copies.Keep("parse-cache-b", 2*gib)
	copies.Keep("parse-cache-c", 2*gib)
	r.folder.Put("logs/a.log", 3*gib+gib/2)
	r.run(t)

	require.Eventually(t, func() bool { return r.s.Result().Passed }, wait, time.Millisecond,
		"the folder has room again once the copies are given back")
	assert.False(t, copies.Kept("parse-cache-a"), "the copy used longest ago goes first")
	assert.False(t, copies.Kept("parse-cache-b"), "2 GiB more is not enough with a alone")
	assert.True(t, copies.Kept("parse-cache-c"), "the folder has room with c kept")
}

// While the folder has room, the check gives back no copy.
func TestAFolderWithRoomKeepsItsCopies(t *testing.T) {
	r, copies := newRigWithCopies(t, 10*time.Millisecond)
	copies.Keep("parse-cache-a", 4*gib)
	r.folder.Put("logs/a.log", 4*gib)
	r.run(t)
	measuredSince(t, r, r.s.Result().CheckedAt)
	assert.True(t, r.s.Result().Passed)
	assert.True(t, copies.Kept("parse-cache-a"))
}

// A full folder whose copies cannot make room stays full: the check gives
// back what it can and fails until the folder drains.
func TestAFullFolderWithoutCopiesToGiveBackStaysFull(t *testing.T) {
	r, copies := newRigWithCopies(t, time.Hour)
	copies.Keep("parse-cache-a", gib/2)
	r.folder.Put("outputs/a-1/target.tar", 9*gib)
	r.run(t)
	res := r.measured(t)
	assert.True(t, res.Failed())
	assert.False(t, copies.Kept("parse-cache-a"), "the copy goes, though it cannot make room alone")
	assert.Contains(t, res.Problem, "most in outputs")
}
