package telemetryport_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

// The pod of a running attempt proves itself with its pod token alone, and the
// worker counts what it took.
func TestARequestOfALivePodIsTakenAndCounted(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	bearer := "Bearer " + r.cluster.sign(t, tokenOf("job-1-x"))

	first := r.send(t, nodetelemetry.PortMetricsPath, bearer, usage(t))
	second := r.send(t, nodetelemetry.PortTracesPath, bearer, nil)

	assert.Equal(t, http.StatusOK, first.status, first.body)
	assert.Empty(t, first.body)
	assert.Equal(t, http.StatusOK, second.status, second.body)
	assert.Equal(t, 1, r.taken(t, "metrics"))
	assert.Equal(t, 1, r.taken(t, "traces"))
}

// Whatever is wrong with the token, the port takes nothing, counts the refusal
// under its reason and still tells the worker's time.
func TestARequestWithoutTheTokenOfALivePodIsRefusedAndCounted(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	r.addPod(t, "job-2", "a-2", corev1.PodSucceeded)
	r.addPod(t, "job-3", "a-3", corev1.PodFailed)
	r.cluster.addKey(t, "secret-key")
	with := func(change func(*token)) string {
		tok := tokenOf("job-1-x")
		change(&tok)
		return "Bearer " + r.cluster.sign(t, tok)
	}
	good := with(func(*token) {})
	// forged says it was signed with key-1, and was signed with another key.
	forged := with(func(tok *token) { tok.pod = "job-1-y" })
	forged = forged[:strings.LastIndex(forged, ".")] + good[strings.LastIndex(good, "."):]
	// unsigned names no algorithm, so nothing signed it.
	unsigned := "Bearer " + base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","kid":"key-1"}`)) + good[strings.Index(good, "."):strings.LastIndex(good, ".")+1]

	for name, c := range map[string]struct {
		authorization string
		status        int
		reason        string
	}{
		"no token":                           {"", 401, "no_token"},
		"another scheme":                     {"Basic dXNlcjpwYXNz", 401, "no_token"},
		"a token that is none":               {"Bearer nonsense", 401, "bad_token"},
		"a token nobody signed":              {unsigned, 401, "bad_token"},
		"a token with its text changed":      {forged, 401, "bad_token"},
		"a key the cluster does not publish": {with(func(tok *token) { tok.key = "secret-key" }), 401, "unknown_key"},
		"another issuer":                     {with(func(tok *token) { tok.issuer = "https://elsewhere.example" }), 401, "other_issuer"},
		"a token for the Kubernetes API":     {with(func(tok *token) { tok.audience = issuer }), 401, "other_audience"},
		"a token that expired": {with(func(tok *token) {
			tok.issued, tok.expires = time.Now().Add(-time.Hour), time.Now().Add(-2*time.Minute)
		}), 401, "expired"},
		"a token of a later time":    {with(func(tok *token) { tok.issued = time.Now().Add(2 * time.Minute) }), 401, "not_yet_valid"},
		"a pod of none of its Jobs":  {with(func(tok *token) { tok.pod = "someone-else" }), 403, "no_live_pod"},
		"an earlier pod of the name": {with(func(tok *token) { tok.uid = "uid-earlier" }), 403, "no_live_pod"},
		"a pod of another namespace": {with(func(tok *token) { tok.namespace = "elsewhere" }), 403, "no_live_pod"},
		"a token of no pod":          {with(func(tok *token) { tok.pod = "" }), 403, "no_live_pod"},
		"a pod that succeeded":       {"Bearer " + r.cluster.sign(t, tokenOf("job-2-x")), 403, "no_live_pod"},
		"a pod that failed":          {"Bearer " + r.cluster.sign(t, tokenOf("job-3-x")), 403, "no_live_pod"},
	} {
		t.Run(name, func(t *testing.T) {
			before := r.refused(t, c.reason)

			a := r.send(t, nodetelemetry.PortMetricsPath, c.authorization, usage(t))

			assert.Equal(t, c.status, a.status, a.body)
			assert.NotEmpty(t, a.body, "the answer says why")
			assert.Equal(t, before+1, r.refused(t, c.reason), a.body)
		})
	}
	assert.Zero(t, r.taken(t, "metrics"))
}

// The port takes a pod's request for the Job that is the pod's controller. The
// label with a Job's name does not count: a pod somebody else made can carry it,
// and so does the pod of a deleted Job while a new Job of the same name runs.
func TestAPodThatOnlyCarriesTheLabelOfAJobIsRefused(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	r.addPodAlone(t, "job-1-stray", "job-1", corev1.PodRunning)
	r.addPodAlone(t, "job-1-earlier", "job-1", corev1.PodRunning, jobAsController("job-1", "uid-of-the-earlier-job"))
	// The worker hears of the pods in the order they were made, so it knows
	// both once it takes what a later one sends.
	r.addPod(t, "job-2", "a-2", corev1.PodRunning)
	r.takes(t, "job-2-x")

	for _, pod := range []string{"job-1-stray", "job-1-earlier"} {
		before := r.refused(t, "no_live_pod")
		a := r.send(t, nodetelemetry.PortMetricsPath, "Bearer "+r.cluster.sign(t, tokenOf(pod)), usage(t))
		assert.Equal(t, http.StatusForbidden, a.status, "%s: %s", pod, a.body)
		assert.Equal(t, before+1, r.refused(t, "no_live_pod"), pod)
	}
}

// The clocks of the worker's machine and of the API server's can differ a
// little, so a token counts a minute before and after its times.
func TestATokenAMomentOutsideItsTimesIsTaken(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	for name, tok := range map[string]func(*token){
		"expired 30 seconds ago": func(tok *token) {
			tok.issued, tok.expires = time.Now().Add(-time.Hour), time.Now().Add(-30*time.Second)
		},
		"valid in 30 seconds": func(tok *token) { tok.issued = time.Now().Add(30 * time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			claims := tokenOf("job-1-x")
			tok(&claims)
			a := r.send(t, nodetelemetry.PortMetricsPath, "Bearer "+r.cluster.sign(t, claims), usage(t))
			assert.Equal(t, http.StatusOK, a.status, a.body)
		})
	}
}

// A pod's token stays valid after the pod is gone, for up to an hour, so the
// port looks at the pod too.
func TestATokenOfADeletedPodIsRefused(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	bearer := "Bearer " + r.cluster.sign(t, tokenOf("job-1-x"))
	require.Equal(t, http.StatusOK, r.send(t, nodetelemetry.PortMetricsPath, bearer, usage(t)).status)

	require.NoError(t, r.kube.CoreV1().Pods(namespace).Delete(context.Background(), "job-1-x", metav1.DeleteOptions{}))

	require.Eventually(t, func() bool {
		return r.send(t, nodetelemetry.PortMetricsPath, bearer, usage(t)).status == http.StatusForbidden
	}, wait, 10*time.Millisecond)
	assert.Positive(t, r.refused(t, "no_live_pod"))
}

// The pod of a Job the worker deletes gets time to stop, and sends its last
// numbers in it.
func TestAPodThatIsBeingDeletedStillSends(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	pods := r.kube.CoreV1().Pods(namespace)
	pod, err := pods.Get(context.Background(), "job-1-x", metav1.GetOptions{})
	require.NoError(t, err)
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	_, err = pods.Update(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)

	a := r.send(t, nodetelemetry.PortMetricsPath, "Bearer "+r.cluster.sign(t, tokenOf("job-1-x")), usage(t))

	assert.Equal(t, http.StatusOK, a.status, a.body)
}

// Only the requests of the span list are taken from a live pod.
func TestARequestThatIsNoneOfThePortsIsRefusedAndCounted(t *testing.T) {
	r := newRig(t, telemetrysends.Config{})
	bearer := "Bearer " + r.cluster.sign(t, tokenOf("job-1-x"))
	atLimit := make([]byte, nodetelemetry.PortBodyLimit)
	for name, c := range map[string]struct {
		method, path, contentType string
		body                      []byte
		status                    int
		reason                    string
	}{
		"another path":          {"POST", "/v1/logs", nodetelemetry.PortContentType, usage(t), 400, "not_telemetry"},
		"another method":        {"PUT", nodetelemetry.PortMetricsPath, nodetelemetry.PortContentType, usage(t), 400, "not_telemetry"},
		"another content type":  {"POST", nodetelemetry.PortMetricsPath, "application/json", []byte("{}"), 400, "not_telemetry"},
		"no protobuf":           {"POST", nodetelemetry.PortMetricsPath, nodetelemetry.PortContentType, []byte("CPU: a lot"), 400, "not_telemetry"},
		"a body at the limit":   {"POST", nodetelemetry.PortTracesPath, nodetelemetry.PortContentType, atLimit, 400, "not_telemetry"},
		"a body over the limit": {"POST", nodetelemetry.PortTracesPath, nodetelemetry.PortContentType, append(atLimit, 0), 413, "too_large"},
	} {
		t.Run(name, func(t *testing.T) {
			before := r.refused(t, c.reason)
			request, err := http.NewRequest(c.method, r.url+c.path, bytes.NewReader(c.body))
			require.NoError(t, err)
			request.Header.Set("Content-Type", c.contentType)
			request.Header.Set("Authorization", bearer)

			a := r.do(t, request)

			assert.Equal(t, c.status, a.status, a.body)
			assert.NotEmpty(t, a.body, "the answer says why")
			assert.Equal(t, before+1, r.refused(t, c.reason), a.body)
		})
	}
	assert.Zero(t, r.taken(t, "metrics"))
	assert.Zero(t, r.taken(t, "traces"))
}
