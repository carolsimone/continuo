package telemetryport_test

import (
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

// checked waits until the check node_telemetry has run and passes, or fails.
func (r *rig) checked(t *testing.T, passes bool) checks.Result {
	t.Helper()
	require.Eventually(t, func() bool {
		result := r.service.Result()
		return result.Passed == passes && !result.CheckedAt.IsZero()
	}, wait, time.Millisecond, "the check never came to %v", passes)
	result := r.service.Result()
	assert.Equal(t, model.WorkerCheckNodeTelemetry, result.Check)
	return result
}

func (r *rig) sendAs(t testing.TB, key string) answer {
	t.Helper()
	tok := tokenOf("job-1-x")
	tok.key = key
	return r.send(t, nodetelemetry.PortMetricsPath, "Bearer "+r.cluster.sign(t, tok), usage(t))
}

// The worker keeps the keys, so a running attempt's sends ask the API server
// nothing.
func TestSendsReadTheClustersKeysOnce(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	r.checked(t, true)

	for range 20 {
		require.Equal(t, http.StatusOK, r.sendAs(t, "key-1").status)
	}

	assert.Equal(t, 1, r.cluster.readCount())
}

// A cluster can change its key at any time. The first token of the new key is
// taken at once.
func TestATokenOfANewKeyIsTakenAfterReadingTheKeysAgain(t *testing.T) {
	r := newRig(t, telemetrysends.Config{UnknownKeyEvery: time.Nanosecond})
	r.checked(t, true)
	r.cluster.publish(t, "key-1", "key-2")

	a := r.sendAs(t, "key-2")

	assert.Equal(t, http.StatusOK, a.status, a.body)
	assert.Equal(t, 2, r.cluster.readCount())
	assert.Zero(t, r.refused(t, "unknown_key"))
}

// Any pod can make up a key, so tokens of unknown keys cannot make the worker
// ask the API server again and again.
func TestTokensOfUnknownKeysReadTheKeysAgainOnlyOnceInAWhile(t *testing.T) {
	r := newRig(t, telemetrysends.Config{UnknownKeyEvery: 300 * time.Millisecond})
	r.checked(t, true)
	r.cluster.addKey(t, "made-up")
	time.Sleep(300 * time.Millisecond)

	var senders sync.WaitGroup
	for range 20 {
		senders.Go(func() { assert.Equal(t, http.StatusUnauthorized, r.sendAs(t, "made-up").status) })
	}
	senders.Wait()

	assert.Equal(t, 2, r.cluster.readCount(), "at the start, and once for all of them")
	assert.Equal(t, 20, r.refused(t, "unknown_key"))
}

// A key the cluster no longer publishes is one it no longer trusts.
func TestATokenOfAKeyTheClusterGaveUpIsRefused(t *testing.T) {
	r := newRig(t, telemetrysends.Config{KeysEvery: 10 * time.Millisecond})
	r.takes(t, "job-1-x")

	r.cluster.publish(t, "key-2")

	require.Eventually(t, func() bool { return r.sendAs(t, "key-1").status == http.StatusUnauthorized }, wait, 10*time.Millisecond)
	assert.Positive(t, r.refused(t, "unknown_key"))
	assert.Equal(t, http.StatusOK, r.sendAs(t, "key-2").status)
}

// Without the keys the worker can tell no token from a made-up one, so it takes
// none and says so in its check. Once it can read them, it takes sends again.
func TestWhileTheKeysCannotBeReadEverySendIsRefused(t *testing.T) {
	c := newCluster(t)
	c.refuse(http.StatusForbidden)
	r := newRigOf(t, c, telemetrysends.Config{RetryEvery: 20 * time.Millisecond, UnknownKeyEvery: time.Hour})

	failed := r.checked(t, false)
	a := r.sendAs(t, "key-1")

	assert.Contains(t, failed.Problem, "the worker cannot read the keys the cluster signs pod tokens with, so it takes no node telemetry: ")
	assert.Contains(t, failed.Problem, "/.well-known/openid-configuration")
	assert.Contains(t, failed.Problem, "system:service-account-issuer-discovery", "what to give the worker's ServiceAccount")
	assert.Equal(t, http.StatusServiceUnavailable, a.status)
	assert.Equal(t, 1, r.refused(t, "keys_unreadable"))
	assert.Equal(t, 1, strings.Count(r.logs.String(), "The check node_telemetry failed"), "the log says it once, not at each try")

	c.refuse(0)
	r.checked(t, true)
	assert.Equal(t, http.StatusOK, r.sendAs(t, "key-1").status)
	assert.Contains(t, r.logs.String(), "The check node_telemetry passes again")
}

// The keys the worker read still count while the API server does not answer. A
// token of a key it does not know then says nothing about the token.
func TestAnAPIServerThatStopsAnsweringLeavesTheKeysReadBefore(t *testing.T) {
	r := newRig(t, telemetrysends.Config{KeysEvery: 20 * time.Millisecond, RetryEvery: 20 * time.Millisecond, UnknownKeyEvery: time.Nanosecond})
	r.checked(t, true)
	r.cluster.publish(t, "key-1")
	r.cluster.addKey(t, "key-2")
	r.cluster.refuse(http.StatusNotFound)

	failed := r.checked(t, false)

	assert.Contains(t, failed.Problem, "cannot read again")
	assert.Equal(t, http.StatusOK, r.sendAs(t, "key-1").status)
	assert.Equal(t, http.StatusServiceUnavailable, r.sendAs(t, "key-2").status)
	assert.Equal(t, 1, r.refused(t, "keys_unreadable"))
	assert.Zero(t, r.refused(t, "unknown_key"))
}

// A token of a new key can be what finds that the keys cannot be read. The
// check fails then, not at the next hourly read, and the worker tries again
// soon.
func TestAReadATokenAsksForChangesTheCheckToo(t *testing.T) {
	r := newRig(t, telemetrysends.Config{UnknownKeyEvery: time.Nanosecond, RetryEvery: 20 * time.Millisecond})
	r.checked(t, true)
	within(t, r.service.Changed(), "nothing told of the first read")
	r.cluster.addKey(t, "key-2")
	r.cluster.refuse(http.StatusNotFound)

	assert.Equal(t, http.StatusServiceUnavailable, r.sendAs(t, "key-2").status)

	within(t, r.service.Changed(), "nothing told of the failed check")
	r.checked(t, false)
	r.cluster.publish(t, "key-1", "key-2")
	r.cluster.refuse(0)
	r.checked(t, true)
	assert.Equal(t, http.StatusOK, r.sendAs(t, "key-2").status)
}

// A page that names no issuer or no key would refuse every pod for a reason
// that is not the pod's.
func TestAClusterThatPublishesNoKeysFailsTheCheck(t *testing.T) {
	c := newCluster(t)
	c.publish(t)
	r := newRigOf(t, c, telemetrysends.Config{})

	failed := r.checked(t, false)

	assert.Contains(t, failed.Problem, "read /openid/v1/jwks: the page names no key")
	assert.Equal(t, http.StatusServiceUnavailable, r.sendAs(t, "key-1").status)
	assert.Equal(t, 1, r.refused(t, "keys_unreadable"))
}

// The network policy check tries the port from a Job pod. What it finds is part
// of the check node_telemetry, which passes only once both are known.
func TestTheCheckFailsWhileAJobPodCannotReachThePort(t *testing.T) {
	r := newRig(t, telemetrysends.Config{PortIsTried: true})
	r.takes(t, "job-1-x")
	assert.Equal(t, checks.Fail(model.WorkerCheckNodeTelemetry, checks.NotCheckedYet, time.Time{}), r.service.Result())

	r.service.PortTried("a Job pod cannot reach the port")
	assert.Equal(t, "a Job pod cannot reach the port", r.checked(t, false).Problem)

	r.service.PortTried("")
	r.checked(t, true)
}

// The network policy check runs every few hours. A pod that sends something shows
// sooner that the port is in reach again, unless the pod is older than the try
// that failed: its connection can be an old one, which many network plugins leave
// open when they block new ones.
func TestANewPodThatSendsShowsThatJobPodsReachThePort(t *testing.T) {
	r := newRig(t, telemetrysends.Config{PortIsTried: true})
	r.takes(t, "job-1-x")
	r.service.PortTried("a Job pod cannot reach the port")
	r.checked(t, false)

	assert.Equal(t, http.StatusUnauthorized, r.send(t, nodetelemetry.PortMetricsPath, "", usage(t)).status)
	assert.False(t, r.service.Result().Passed, "a request that is refused can come from anywhere")
	assert.Equal(t, http.StatusOK, r.sendAs(t, "key-1").status)
	assert.False(t, r.service.Result().Passed, "the pod is older than the failed try")

	r.addPod(t, "job-2", "a-2", corev1.PodRunning)
	r.takes(t, "job-2-x")
	assert.True(t, r.service.Result().Passed, r.service.Result().Problem)
	assert.Contains(t, r.logs.String(), "The check node_telemetry passes again")
}

// A person who asks for the checks on the worker page gets the keys read again,
// and an answer also when nothing changed.
func TestAPersonsAskReadsTheKeysAgain(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	first := r.checked(t, true)
	within(t, r.service.Changed(), "nothing told of the first read")

	r.service.RunAgain()

	within(t, r.service.Changed(), "no answer to the ask")
	assert.True(t, r.service.Result().CheckedAt.After(first.CheckedAt))
	assert.Equal(t, 2, r.cluster.readCount())
}

// A pod whose sends are refused goes on sending every second, for hours. The
// metrics count them all, and the log says it once a minute for each reason.
func TestTheLogSaysOnceWhyRequestsAreRefused(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	for range 5 {
		r.send(t, nodetelemetry.PortMetricsPath, "", usage(t))
		r.send(t, nodetelemetry.PortMetricsPath, "Bearer nonsense", usage(t))
	}

	assert.Equal(t, 5, r.refused(t, "no_token"))
	assert.Equal(t, 5, r.refused(t, "bad_token"))
	assert.Equal(t, 1, strings.Count(r.logs.String(), "reason=no_token"))
	assert.Equal(t, 1, strings.Count(r.logs.String(), "reason=bad_token"))
	assert.NotContains(t, r.logs.String(), "nonsense", "the log holds no token")
}
