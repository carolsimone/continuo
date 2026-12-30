package checks_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var at = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

func passAll(b *checks.Board) {
	for _, c := range checks.StartUpChecks() {
		b.End(checks.Pass(c, at))
	}
}

func TestANewBoardHoldsEveryStartUpCheckNotCheckedYet(t *testing.T) {
	b := checks.NewBoard()
	require.Len(t, b.Results(), 5)
	for i, c := range checks.StartUpChecks() {
		r := b.Results()[i]
		assert.Equal(t, c, r.Check)
		assert.False(t, r.Passed)
		assert.Equal(t, checks.NotCheckedYet, r.Problem)
		assert.True(t, r.CheckedAt.IsZero())
	}
	assert.False(t, b.Proven())
	report := checks.Judge(b)
	assert.False(t, report.Ready)
	assert.Equal(t, model.WorkerCheckKubernetesPermissions, report.Blocker.Check, "the first check in vocabulary order is named")
}

func TestTheWorkerTakesNoWorkUntilEveryStartUpCheckPassedAtOnce(t *testing.T) {
	b := checks.NewBoard()
	b.End(checks.Pass(model.WorkerCheckKubernetesPermissions, at))
	b.End(checks.Pass(model.WorkerCheckImages, at))
	b.End(checks.Fail(model.WorkerCheckWarehouse, "the login of sales (warehouse) cannot reach the warehouse", at))
	b.End(checks.Pass(model.WorkerCheckQuota, at))
	b.End(checks.Pass(model.WorkerCheckNetworkPolicy, at))

	report := checks.Judge(b)
	assert.False(t, report.Ready)
	assert.Equal(t, model.WorkerCheckWarehouse, report.Blocker.Check)
	assert.Contains(t, report.Blocker.Problem, "cannot reach the warehouse")

	// The warehouse passes while the images fail: not every check passed at
	// once, so the worker still takes no work.
	b.End(checks.Fail(model.WorkerCheckImages, "cannot pull x", at))
	b.End(checks.Pass(model.WorkerCheckWarehouse, at))
	assert.False(t, b.Proven())
	assert.Equal(t, model.WorkerCheckImages, checks.Judge(b).Blocker.Check)

	b.End(checks.Pass(model.WorkerCheckImages, at))
	assert.True(t, b.Proven())
	assert.True(t, checks.Judge(b).Ready)
}

func TestAFailedReCheckIsReportedWhileTheWorkerKeepsTakingWork(t *testing.T) {
	b := checks.NewBoard()
	passAll(&b)
	b.Begin(model.WorkerCheckWarehouse)
	b.End(checks.Fail(model.WorkerCheckWarehouse, "the login of crm (warehouse) cannot reach the warehouse", at))

	report := checks.Judge(b)
	assert.True(t, report.Ready, "a start-up check that failed after the worker was ready does not stop work")
	assert.Zero(t, report.Blocker)
	failed := report.Results[2]
	assert.Equal(t, model.WorkerCheckWarehouse, failed.Check)
	assert.False(t, failed.Passed)
	assert.Contains(t, failed.Problem, "crm")
	assert.Equal(t, []model.WorkerCheck{model.WorkerCheckWarehouse}, b.Failed())
}

func TestTheBucketTheFileFolderThePolicyFileTheMaximumJobSizeAndTheClockStopWorkWheneverTheyFail(t *testing.T) {
	b := checks.NewBoard()
	passAll(&b)
	for _, c := range []model.WorkerCheck{model.WorkerCheckLogBucket, model.WorkerCheckFileFolder, model.WorkerCheckPolicyFile,
		model.WorkerCheckMaxJobSize, model.WorkerCheckClock} {
		report := checks.Judge(b, checks.Fail(c, "broken", at))
		assert.False(t, report.Ready, "%s", c)
		assert.Equal(t, c, report.Blocker.Check)
	}
}

func TestResultsAreListedInVocabularyOrder(t *testing.T) {
	b := checks.NewBoard()
	passAll(&b)
	report := checks.Judge(b, checks.Pass(model.WorkerCheckClock, at), checks.Pass(model.WorkerCheckLogBucket, at),
		checks.Pass(model.WorkerCheckPolicyFile, at), checks.Pass(model.WorkerCheckFileFolder, at), checks.NodeTelemetry(checks.Part{At: at}), checks.Pause(nil),
		checks.MaxJobSize(nil))
	var got []model.WorkerCheck
	for _, r := range report.Results {
		got = append(got, r.Check)
	}
	assert.Equal(t, model.WorkerChecks(), got)
}

func TestARunningCheckKeepsItsLastResult(t *testing.T) {
	b := checks.NewBoard()
	passAll(&b)
	b.Begin(model.WorkerCheckImages)
	r := b.Results()[1]
	assert.True(t, r.Running)
	assert.True(t, r.Passed, "the last result stays while the check runs again")
	b.End(checks.Pass(model.WorkerCheckImages, at.Add(time.Minute)))
	r = b.Results()[1]
	assert.False(t, r.Running)
	assert.Equal(t, at.Add(time.Minute), r.CheckedAt)
}

func TestACloneSharesNothing(t *testing.T) {
	b := checks.NewBoard()
	c := b.Clone()
	passAll(&c)
	assert.False(t, b.Proven())
	assert.True(t, c.Proven())
}

func TestAProvenBoardHoldsNoCheck(t *testing.T) {
	b := checks.ProvenBoard()
	assert.Empty(t, b.Results())
	assert.True(t, checks.Judge(b).Ready)
}

func TestARefusalNamesTheCheckAndItsProblem(t *testing.T) {
	assert.Equal(t, "worker not ready, check warehouse failed: the login of sales (warehouse) cannot reach the warehouse: refused",
		checks.RefusalText(checks.Fail(model.WorkerCheckWarehouse, "the login of sales (warehouse) cannot reach the warehouse: refused", at)))
	assert.Equal(t, "worker not ready, check images has not run to its end yet",
		checks.RefusalText(checks.NewBoard().Results()[1]))
}

// The policy file check passes while the worker holds a file it can follow,
// and fails naming why it holds none.
func TestThePolicyFileCheckNamesWhyTheWorkerHoldsNoFile(t *testing.T) {
	assert.Equal(t, checks.Pass(model.WorkerCheckPolicyFile, time.Time{}), checks.PolicyFile(nil))
	assert.Equal(t, checks.Fail(model.WorkerCheckPolicyFile, "the policy file is not signed by the tenant's key", time.Time{}),
		checks.PolicyFile(errors.New("the policy file is not signed by the tenant's key")))
}

// Blocker names the same check Judge does, in every state of the board and
// the other checks, so the attempt owner refuses a Run for the check the
// connector reports.
func TestTheBlockerIsTheCheckJudgeNames(t *testing.T) {
	failedWarehouse := checks.NewBoard()
	passAll(&failedWarehouse)
	failedWarehouse.End(checks.Fail(model.WorkerCheckWarehouse, "cannot reach", at))
	halfChecked := checks.NewBoard()
	halfChecked.End(checks.Pass(model.WorkerCheckKubernetesPermissions, at))
	halfChecked.End(checks.Fail(model.WorkerCheckQuota, "no room", at))
	for name, tc := range map[string]struct {
		board  checks.Board
		others []checks.Result
		want   model.WorkerCheck
	}{
		"a new board":                         {board: checks.NewBoard(), want: model.WorkerCheckKubernetesPermissions},
		"a board checked in part":             {board: halfChecked, want: model.WorkerCheckImages},
		"a ready worker whose re-check fails": {board: failedWarehouse},
		"a ready worker whose bucket fails": {board: failedWarehouse, others: []checks.Result{
			checks.Pass(model.WorkerCheckPolicyFile, at), checks.Fail(model.WorkerCheckLogBucket, "denied", at)}, want: model.WorkerCheckLogBucket},
		"the file folder after the bucket, before the policy file": {board: failedWarehouse, others: []checks.Result{
			checks.PolicyFile(errors.New("missing")), checks.Fail(model.WorkerCheckFileFolder, "full", at), checks.Pass(model.WorkerCheckLogBucket, at)},
			want: model.WorkerCheckFileFolder},
		"a start-up check before the clock": {board: halfChecked, others: []checks.Result{
			checks.Fail(model.WorkerCheckClock, "off", at)}, want: model.WorkerCheckImages},
		"a proven board with no checks": {board: checks.ProvenBoard(), others: []checks.Result{
			checks.Fail(model.WorkerCheckPolicyFile, "missing", at)}, want: model.WorkerCheckPolicyFile},
	} {
		t.Run(name, func(t *testing.T) {
			blocker, blocked := checks.Blocker(tc.board, tc.others...)
			report := checks.Judge(tc.board, tc.others...)
			assert.Equal(t, tc.want, blocker.Check)
			assert.Equal(t, tc.want != "", blocked)
			assert.Equal(t, report.Blocker, blocker)
			assert.Equal(t, !report.Ready, blocked)
		})
	}
}

// The attempt owner judges every Run, so Blocker allocates nothing.
func TestTheBlockerAllocatesNothing(t *testing.T) {
	b := checks.NewBoard()
	passAll(&b)
	bucket, policy := checks.Pass(model.WorkerCheckLogBucket, at), checks.PolicyFile(nil)
	allocs := testing.AllocsPerRun(100, func() {
		if _, blocked := checks.Blocker(b, bucket, policy); blocked {
			t.Fatal("a proven board with passing checks blocks nothing")
		}
	})
	assert.Zero(t, allocs)
}

// A check that runs again keeps its last result, but the board is not proven
// while it runs: a full re-check before the worker was ready proves the
// board only once every check of it ended and passed.
func TestTheBoardIsNotProvenWhileAStartUpCheckRuns(t *testing.T) {
	b := checks.NewBoard()
	for _, c := range checks.StartUpChecks() {
		if c == model.WorkerCheckWarehouse {
			b.End(checks.Fail(c, "cannot reach", at))
			continue
		}
		b.End(checks.Pass(c, at))
	}
	require.False(t, b.Proven())
	for _, c := range checks.StartUpChecks() {
		b.Begin(c)
	}
	b.End(checks.Pass(model.WorkerCheckWarehouse, at))
	assert.False(t, b.Proven(), "the other checks run again: their last passes prove nothing")
	b.End(checks.Pass(model.WorkerCheckKubernetesPermissions, at))
	b.End(checks.Fail(model.WorkerCheckImages, "cannot pull x", at))
	b.End(checks.Pass(model.WorkerCheckQuota, at))
	b.End(checks.Pass(model.WorkerCheckNetworkPolicy, at))
	assert.False(t, b.Proven())
	b.Begin(model.WorkerCheckImages)
	b.End(checks.Pass(model.WorkerCheckImages, at))
	assert.True(t, b.Proven())
}

// A check the worker's settings switch off is held as off, with its reason:
// it never keeps the worker from taking work, never counts against the
// board's proof, and is no failed check to run again.
func TestACheckSwitchedOffNeverKeepsTheWorkerFromWork(t *testing.T) {
	const reason = "switched off: no Job network policy limits what a Job pod reaches"
	b := checks.NewBoard(checks.Off(model.WorkerCheckNetworkPolicy, reason))
	require.Len(t, b.Results(), 5)
	for _, c := range checks.StartUpChecks() {
		if c != model.WorkerCheckNetworkPolicy {
			b.End(checks.Pass(c, at))
		}
	}

	assert.True(t, b.Proven())
	report := checks.Judge(b)
	assert.True(t, report.Ready)
	assert.Empty(t, b.Failed())
	off, ok := b.Result(model.WorkerCheckNetworkPolicy)
	require.True(t, ok)
	assert.Equal(t, checks.Result{Check: model.WorkerCheckNetworkPolicy, Off: true, Problem: reason}, off)
	assert.Contains(t, report.Results, off)
}

// While a start-up check fails before the worker was ready, the check a
// refusal names is that one, whichever check is off.
func TestTheBlockerNeverNamesACheckSwitchedOff(t *testing.T) {
	b := checks.NewBoard(checks.Off(model.WorkerCheckNetworkPolicy, "switched off"))
	b.End(checks.Pass(model.WorkerCheckKubernetesPermissions, at))
	b.End(checks.Pass(model.WorkerCheckImages, at))
	b.End(checks.Pass(model.WorkerCheckWarehouse, at))
	b.End(checks.Fail(model.WorkerCheckQuota, "no room", at))

	blocker, blocked := checks.Blocker(b)
	assert.True(t, blocked)
	assert.Equal(t, model.WorkerCheckQuota, blocker.Check)
	assert.Equal(t, []model.WorkerCheck{model.WorkerCheckQuota}, b.Failed())
}

// The pause check passes while the customer has not paused the worker, and
// fails naming the pause, or why the worker cannot tell, with no time: the
// worker watches the switch rather than runs it.
func TestThePauseCheckNamesThePause(t *testing.T) {
	assert.Equal(t, checks.Pass(model.WorkerCheckPause, time.Time{}), checks.Pause(nil))
	assert.Equal(t, checks.Fail(model.WorkerCheckPause, "paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)", time.Time{}),
		checks.Pause(errors.New("paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)")))
}

// A pause keeps the worker from work before and after its start-up checks
// have passed at once, and is named before every other check that keeps it
// from work: the customer's decision is the reason a Run is refused.
func TestAPauseStopsWorkAndIsNamedFirst(t *testing.T) {
	paused := checks.Pause(errors.New("paused by the customer"))
	proven := checks.NewBoard()
	passAll(&proven)
	for name, tc := range map[string]struct {
		board  checks.Board
		others []checks.Result
	}{
		"a proven board":                    {board: proven},
		"a board whose checks have not run": {board: checks.NewBoard()},
		"a failed bucket, policy file, clock": {board: proven, others: []checks.Result{
			checks.Fail(model.WorkerCheckLogBucket, "denied", at), checks.PolicyFile(errors.New("missing")),
			checks.Fail(model.WorkerCheckClock, "off", at)}},
	} {
		t.Run(name, func(t *testing.T) {
			others := append([]checks.Result{paused}, tc.others...)
			blocker, blocked := checks.Blocker(tc.board, others...)
			require.True(t, blocked)
			assert.Equal(t, model.WorkerCheckPause, blocker.Check)
			report := checks.Judge(tc.board, others...)
			assert.False(t, report.Ready)
			assert.Equal(t, blocker, report.Blocker)
			assert.Equal(t, model.WorkerCheckPause, report.Results[0].Check, "the pause is listed first")
		})
	}
	assert.True(t, checks.Judge(proven, checks.Pause(nil)).Ready, "a worker not paused takes work")
}

// A Run refused while the worker is paused says so plainly: it is the
// customer's decision, not a check that failed.
func TestARefusalForThePauseSaysTheWorkerIsPaused(t *testing.T) {
	assert.Equal(t, "worker not ready: paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)",
		checks.RefusalText(checks.Pause(errors.New("paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)"))))
}

// The pause's problem is bounded like every check's, so a long text a port
// returns never reaches a refusal, a log or the stored results whole.
func TestThePausesProblemIsBounded(t *testing.T) {
	r := checks.Pause(errors.New(strings.Repeat("x", 5000)))
	assert.LessOrEqual(t, len(r.Problem), 2000)
	assert.True(t, strings.HasSuffix(r.Problem, "…"))
}

// Node telemetry is nice to have, and the nodes are the work: a worker that
// cannot get it takes work all the same, before and after its start-up checks
// passed, and reports the failed check.
func TestTheNodeTelemetryCheckNeverKeepsTheWorkerFromWork(t *testing.T) {
	failed := checks.Fail(model.WorkerCheckNodeTelemetry, "no keys", at)

	report := checks.Judge(checks.ProvenBoard(), failed)
	assert.True(t, report.Ready)
	assert.Equal(t, []checks.Result{failed}, report.Results)

	board := checks.NewBoard()
	for _, c := range checks.StartUpChecks() {
		board.End(checks.Pass(c, at))
	}
	assert.True(t, checks.Judge(board, failed, checks.Pass(model.WorkerCheckClock, at)).Ready)
	report = checks.Judge(checks.NewBoard(), failed)
	assert.Equal(t, model.WorkerCheckKubernetesPermissions, report.Blocker.Check)
}

func TestTheNodeTelemetryCheckPassesOnceEachPartIsKnownAndGood(t *testing.T) {
	good, later := checks.Part{At: at}, checks.Part{At: at.Add(time.Minute)}
	bad := checks.Part{Problem: "no keys", At: at.Add(time.Second)}

	assert.Equal(t, checks.Pass(model.WorkerCheckNodeTelemetry, later.At), checks.NodeTelemetry(good, later))
	assert.Equal(t, checks.Fail(model.WorkerCheckNodeTelemetry, "no keys", later.At), checks.NodeTelemetry(bad, later))
	assert.Equal(t, checks.Fail(model.WorkerCheckNodeTelemetry, "no keys; no way in", bad.At),
		checks.NodeTelemetry(bad, checks.Part{Problem: "no way in", At: at}))
	assert.Equal(t, checks.Fail(model.WorkerCheckNodeTelemetry, checks.NotCheckedYet, time.Time{}), checks.NodeTelemetry(good, checks.Part{}))
	assert.Equal(t, checks.Fail(model.WorkerCheckNodeTelemetry, "no keys", bad.At), checks.NodeTelemetry(bad, checks.Part{}))
}

// The maximum Job size check passes while the worker knows the maximum, and
// otherwise names why it does not, kept short whatever the ConfigMap holds.
func TestTheMaximumJobSizeCheckNamesWhyTheWorkerKnowsNone(t *testing.T) {
	assert.Equal(t, checks.Pass(model.WorkerCheckMaxJobSize, time.Time{}), checks.MaxJobSize(nil))
	assert.Equal(t, checks.Fail(model.WorkerCheckMaxJobSize, "the ConfigMap is missing", time.Time{}), checks.MaxJobSize(errors.New("the ConfigMap is missing")))
	assert.Less(t, len(checks.MaxJobSize(errors.New(strings.Repeat("x", 5000))).Problem), 2100)
	assert.Equal(t, "worker not ready, check max_job_size failed: the ConfigMap is missing",
		checks.RefusalText(checks.MaxJobSize(errors.New("the ConfigMap is missing"))))
}
