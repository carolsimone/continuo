package checks_test

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var network = checks.Network{
	Image:            "ghcr.io/carolsimone/continuo-worker@sha256:1",
	FileAddress:      "worker.analytics.svc:8099",
	TelemetryAddress: "worker.analytics.svc:8101",
	StatusAddress:    "10.244.0.5:8097",
}

// The network policy check runs one container of the worker's own image,
// with no secret role, that tries the worker's file port, its telemetry port and
// its status port; it reads the API server's address from its own pod.
func TestTheNetworkCheckJobRunsTheWorkersOwnImageWithTheWorkersAddresses(t *testing.T) {
	r := checks.NetworkJob(network)

	require.NoError(t, r.Check())
	assert.Equal(t, "network-policy", r.Job.Kind)
	assert.Empty(t, r.Job.Project)
	assert.Equal(t, uint32(checks.JobStartTimeout.Seconds()), r.Job.StartTimeoutSeconds)
	assert.Equal(t, uint32(checks.JobDeadline.Seconds()), r.Job.DeadlineSeconds)
	require.Len(t, r.Containers, 1)
	c := r.Containers[0]
	assert.Equal(t, network.Image, c.Image)
	assert.Equal(t, []string{"worker", "check-network", "worker.analytics.svc:8099", "worker.analytics.svc:8101", "10.244.0.5:8097"}, c.Command)
	assert.Empty(t, c.Roles)
	assert.Equal(t, recipe.ProfileNonroot, c.Profile)
	assert.False(t, c.Init)
}

func TestTheNetworkVerdictNamesEveryAddressAJobPodReachedWrongly(t *testing.T) {
	file := checks.Reach{Address: "worker.analytics.svc:8099", Connected: true}
	apiServer := checks.Reach{Address: "10.96.0.1:443", Err: "i/o timeout"}
	status := checks.Reach{Address: "10.244.0.5:8097", Err: "i/o timeout"}
	reached := func(r checks.Reach) checks.Reach { r.Connected, r.Err = true, ""; return r }

	for name, tc := range map[string]struct {
		file, apiServer, status checks.Reach
		want                    string
	}{
		"the policy holds": {file: file, apiServer: apiServer, status: status},
		"the API server is reached": {file: file, apiServer: reached(apiServer), status: status,
			want: "a Job pod reached the Kubernetes API server at 10.96.0.1:443: this cluster does not enforce network policies, " +
				"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address"},
		"the status port is reached": {file: file, apiServer: apiServer, status: reached(status),
			want: "a Job pod reached the worker's status port at 10.244.0.5:8097: this cluster does not enforce network policies, " +
				"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address"},
		"both are reached": {file: file, apiServer: reached(apiServer), status: reached(status),
			want: "a Job pod reached the Kubernetes API server at 10.96.0.1:443 and the worker's status port at 10.244.0.5:8097: " +
				"this cluster does not enforce network policies, the worker's namespace has no Job network policy, or a destination of " +
				"the Job network policy holds those addresses"},
		"the file port is not reached": {file: checks.Reach{Address: file.Address, Err: "dial tcp: lookup worker.analytics.svc: i/o timeout"},
			apiServer: apiServer, status: status,
			want: "a Job pod cannot reach the worker's file port at worker.analytics.svc:8099 (dial tcp: lookup worker.analytics.svc: " +
				"i/o timeout), which every Job's staging needs: the Job network policy, or the cluster's DNS, keeps Job pods from it"},
		"the file port is not reached and the API server is": {file: checks.Reach{Address: file.Address, Err: "connection refused"},
			apiServer: reached(apiServer), status: status,
			want: "a Job pod reached the Kubernetes API server at 10.96.0.1:443: this cluster does not enforce network policies, " +
				"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address; a Job pod cannot reach the worker's file port at " +
				"worker.analytics.svc:8099 (connection refused), which every Job's staging needs: the Job network policy, or the " +
				"cluster's DNS, keeps Job pods from it"},
		"the pod names no API server": {file: file, apiServer: checks.Reach{}, status: status,
			want: "the check Job's pod names no Kubernetes API server (KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT), " +
				"so the check cannot try it"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, checks.NetworkVerdict(tc.file, tc.apiServer, tc.status))
		})
	}
}

func TestTheNetworkProblemIsTheVerdictItsContainerPrinted(t *testing.T) {
	ended := func(exit int32, message string) checks.JobOutcome {
		return checks.JobOutcome{Containers: []checks.ContainerOutcome{{Name: "network", Image: network.Image, Ended: true,
			ExitCode: exit, Message: message}}}
	}
	verdict := "a Job pod reached the Kubernetes API server at 10.96.0.1:443: this cluster does not enforce network policies, " +
		"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address"

	for name, tc := range map[string]struct {
		outcome checks.JobOutcome
		want    string
	}{
		"the policy holds":          {outcome: ended(0, "")},
		"a Job pod reaches wrongly": {outcome: ended(1, "trying 3 addresses\n"+verdict+"\n"), want: verdict},
		"the container says nothing": {outcome: ended(2, ""), want: "the network policy check's Job did not run to its end: " +
			"its container network exited 2"},
		"the image cannot be pulled": {outcome: checks.JobOutcome{Containers: []checks.ContainerOutcome{{Name: "network",
			Image: network.Image, Waiting: "ErrImagePull: unauthorized"}}},
			want: "the network policy check's Job did not run to its end: its container network could not start " +
				"(ghcr.io/carolsimone/continuo-worker@sha256:1): ErrImagePull: unauthorized"},
		"no pod starts": {outcome: checks.JobOutcome{Problem: "did not start a container within 2m0s: Kubernetes created no pod for it",
			Containers: []checks.ContainerOutcome{{Name: "network", Image: network.Image}}},
			want: "the network policy check's Job did not start a container within 2m0s: Kubernetes created no pod for it"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, checks.NetworkProblem(tc.outcome))
		})
	}
}

// The step tells apart what stops the worker's Jobs from what stops their node
// telemetry alone: a telemetry port no Job pod reaches fails no network policy
// check.
func TestTheTelemetryPortProblemIsReadBesideTheNetworkProblem(t *testing.T) {
	ended := func(exit int32, lines ...string) checks.JobOutcome {
		return checks.JobOutcome{Containers: []checks.ContainerOutcome{{Name: "network", Image: network.Image, Ended: true,
			ExitCode: exit, Message: strings.Join(lines, "\n") + "\n"}}}
	}
	unreached := checks.TelemetryPortVerdict(checks.Reach{Address: "worker.analytics.svc:8101", Err: "i/o timeout"})
	require.Equal(t, "a Job pod cannot reach the worker's telemetry port at worker.analytics.svc:8101 (i/o timeout), so continuo shows "+
		"less of what the nodes do: the Job network policy, the worker's own network policy, or the cluster's DNS, keeps Job pods from it", unreached)
	require.Empty(t, checks.TelemetryPortVerdict(checks.Reach{Address: "worker.analytics.svc:8101", Connected: true}))
	const other = "a Job pod reached the worker's status port at 10.244.0.5:8097: this cluster does not enforce network policies"

	for name, tc := range map[string]struct {
		outcome            checks.JobOutcome
		network, telemetry string
		tried              bool
	}{
		"every address is as the policy says": {outcome: ended(0, "did not reach 10.244.0.5:8097"), tried: true},
		"the telemetry port alone is not":     {outcome: ended(checks.TelemetryPortVerdictExit, "tried", unreached), telemetry: unreached, tried: true},
		"another address alone is not":        {outcome: ended(checks.NetworkVerdictExit, "tried", other), network: other, tried: true},
		"both are not": {outcome: ended(checks.NetworkVerdictExit, "tried", unreached, other), network: other,
			telemetry: unreached, tried: true},
		"the step failed": {outcome: ended(2, "wrong arguments"),
			network: "the network policy check's Job did not run to its end: its container network exited 2: wrong arguments"},
		"the Job did not run": {outcome: checks.JobOutcome{Problem: "could not run: no"}, network: "the network policy check's Job could not run: no"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.network, checks.NetworkProblem(tc.outcome))
			telemetry, tried := checks.TelemetryPortProblem(tc.outcome)
			assert.Equal(t, tc.telemetry, telemetry)
			assert.Equal(t, tc.tried, tried)
		})
	}
}

// The reason a network policy check that is off gives names the setting that
// switched it off.
func TestTheNetworkPolicyCheckOffNamesItsSetting(t *testing.T) {
	r := checks.NetworkPolicyOff()
	assert.True(t, r.Off)
	assert.Contains(t, r.Problem, "WORKER_JOB_NETWORK_POLICY")
	assert.Contains(t, r.Problem, "nothing limits what a Job pod reaches")
}
