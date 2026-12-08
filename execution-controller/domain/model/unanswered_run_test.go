package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startBy is the start-by time of the Runs these tests judge.
var startBy = time.Date(2026, 12, 8, 10, 15, 0, 0, time.UTC)

// handedOver returns an attempt handed to the worker whose Run must start by
// startBy.
func handedOver(t *testing.T) *model.Deployment {
	t.Helper()
	d := model.NewDeployment(deployableCmd(), nil, startBy.Add(-time.Minute))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", startBy))
	return d
}

// An unanswered Run is not due at its start-by time, nor 29 seconds after it:
// the worker may still answer. It is due 30 seconds after it.
func TestAnUnansweredRunIsDueThirtySecondsAfterItsStartBy(t *testing.T) {
	u := model.UnansweredRun{Deployment: handedOver(t), Worker: model.WorkerReach{OfflineSince: startBy.Add(-time.Minute)}}

	for _, at := range []time.Duration{0, 29 * time.Second} {
		_, _, due := u.Judge(startBy.Add(at))
		assert.False(t, due, "%s after the start-by time", at)
	}
	reason, _, due := u.Judge(startBy.Add(30 * time.Second))
	assert.True(t, due)
	assert.Equal(t, pkgmodel.FailureReasonWorkerOffline, reason)
}

// Each case of the worker's connection at the judgement, and the reason the
// attempt fails for.
func TestAnUnansweredRunFailsForWhatKeptItsAnswerAway(t *testing.T) {
	onTime := startBy.Add(32 * time.Second)
	for name, c := range map[string]struct {
		sent    bool
		reach   model.WorkerReach
		at      time.Time
		reason  pkgmodel.FailureReason
		message string
	}{
		"no connection: the worker is offline": {
			reach:   model.WorkerReach{OfflineSince: startBy.Add(-5 * time.Minute)},
			at:      onTime,
			reason:  pkgmodel.FailureReasonWorkerOffline,
			message: "worker offline since 2026-12-08T10:10:00Z",
		},
		"its connection opened only after the start-by time: it was offline at the start-by time": {
			reach:   model.WorkerReach{Connected: true, ConnectedSince: startBy.Add(10 * time.Second)},
			at:      onTime,
			reason:  pkgmodel.FailureReasonWorkerOffline,
			message: "the worker's connection opened at 2026-12-08T10:15:10Z, after the Run's start-by time 2026-12-08T10:15:00Z",
		},
		"connected since before the start-by time, the Run never sent: our side did not deliver it": {
			reach:   model.WorkerReach{Connected: true, ConnectedSince: startBy.Add(-time.Minute)},
			at:      onTime,
			reason:  pkgmodel.FailureReasonControlPlaneUnavailable,
			message: "continuo could not deliver the Run in time; it runs again (the worker was connected since 2026-12-08T10:14:00Z, but no execution-controller instance sent the Run)",
		},
		"connected since before the start-by time, the Run sent: the worker did not answer it": {
			sent:    true,
			reach:   model.WorkerReach{Connected: true, ConnectedSince: startBy.Add(-time.Minute)},
			at:      onTime,
			reason:  pkgmodel.FailureReasonWorkerOffline,
			message: "the worker, connected since 2026-12-08T10:14:00Z, did not answer the Run sent to it",
		},
		"a lease its instance stopped renewing: our instance stopped": {
			reach:   model.WorkerReach{LeaseRanOut: true, OfflineSince: startBy.Add(-20 * time.Second)},
			at:      onTime,
			reason:  pkgmodel.FailureReasonControlPlaneUnavailable,
			message: "continuo could not deliver the Run in time; it runs again (the execution-controller instance that held the worker's connection stopped renewing it at 2026-12-08T10:14:40Z)",
		},
		"a lease its instance stopped renewing long ago: the worker stays away on its own side": {
			reach:   model.WorkerReach{LeaseRanOut: true, OfflineSince: onTime.Add(-model.ReconnectWithin - time.Second)},
			at:      onTime,
			reason:  pkgmodel.FailureReasonWorkerOffline,
			message: "worker offline since 2026-12-08T10:13:46Z",
		},
		"judged late: execution-controller or Postgres was down when the Run was due": {
			reach:   model.WorkerReach{OfflineSince: startBy.Add(-5 * time.Minute)},
			at:      startBy.Add(30*time.Second + model.UnansweredRunJudgedLate + time.Second),
			reason:  pkgmodel.FailureReasonControlPlaneUnavailable,
			message: "continuo could not deliver the Run in time; it runs again (execution-controller judged the Run 31s after it was due: execution-controller or Postgres was down)",
		},
	} {
		t.Run(name, func(t *testing.T) {
			reason, message, due := model.UnansweredRun{Deployment: handedOver(t), RunSent: c.sent, Worker: c.reach}.Judge(c.at)
			require.True(t, due)
			assert.Equal(t, c.reason, reason)
			assert.Equal(t, c.message, message)
		})
	}
}

// Failing an unanswered Run ends the attempt failed for the reason judged,
// with its message, and frees its Job capacity.
func TestFailingAnUnansweredRunFailsTheAttempt(t *testing.T) {
	d := handedOver(t)

	require.NoError(t, d.FailUnanswered(pkgmodel.FailureReasonWorkerOffline, "worker offline since 2026-12-08T10:10:00Z"))

	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonWorkerOffline}, model.Classify(d.Facts()))
	assert.Equal(t, "worker offline since 2026-12-08T10:10:00Z", d.Facts().Message)
}

// Only an attempt whose Run awaits the worker's answer can fail unanswered:
// one the worker accepted cannot.
func TestAnAcceptedRunCannotFailUnanswered(t *testing.T) {
	d := handedOver(t)
	d.MarkAccepted(startBy)

	assert.Error(t, d.FailUnanswered(pkgmodel.FailureReasonWorkerOffline, "worker offline"))
}

// A Run withdrawn because it went unanswered is withdrawn for the reason its
// attempt fails for.
func TestAnUnsentRunIsWithdrawnForTheReasonItsAttemptFails(t *testing.T) {
	assert.Equal(t, pkgmodel.IntentWithdrawalReasonWorkerOffline, model.WithdrawalReasonOf(pkgmodel.FailureReasonWorkerOffline))
	assert.Equal(t, pkgmodel.IntentWithdrawalReasonControlPlaneUnavailable,
		model.WithdrawalReasonOf(pkgmodel.FailureReasonControlPlaneUnavailable))
}
