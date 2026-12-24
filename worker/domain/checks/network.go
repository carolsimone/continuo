package checks

import (
	"strings"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Network is what the network policy check (model.WorkerCheckNetworkPolicy)
// tries from the pod of a check Job, which the Job network policy limits as
// it limits the pod of every Job of the worker: the worker's file port, which
// every Job pod must reach for its staging, its telemetry port, which a Job
// runs without, and its status port on its own pod, which no Job pod may
// reach. The pod reads the fourth address, the Kubernetes API server's, which
// no Job pod may reach either, from its own environment
// (KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT, which Kubernetes gives
// every container).
type Network struct {
	// Image is the worker's own image (WORKER_IMAGE), whose check-network
	// step tries the four addresses.
	Image string
	// FileAddress is the host:port at which the pods of the worker's Jobs
	// reach its file port (WORKER_FILE_URL).
	FileAddress string
	// TelemetryAddress is the host:port at which they reach its telemetry
	// port (WORKER_TELEMETRY_URL).
	TelemetryAddress string
	// StatusAddress is the host:port of the worker's status port on its own
	// pod (WORKER_POD_IP and HTTP_PORT).
	StatusAddress string
}

// networkContainer is the one container of the network policy check's Job.
const networkContainer = "network"

// NetworkJob is the recipe of the network policy check's Job: one container
// of the worker's own image that runs its check-network step with the file, the
// telemetry and the status address, as the nonroot profile, with no secret role.
func NetworkJob(n Network) recipe.Recipe {
	r := newJob("network-policy", "")
	r.Containers = []recipe.Container{{Name: networkContainer, Image: n.Image,
		Command: []string{"worker", "check-network", n.FileAddress, n.TelemetryAddress, n.StatusAddress}, Profile: recipe.ProfileNonroot}}
	return withScratch(r)
}

// The exit codes of a check-network step that tried every address and found one
// not as it must be; any other exit code but 0 means the step itself failed.
const (
	// NetworkVerdictExit says that its last line is its verdict on the
	// addresses the network policy check judges (NetworkVerdict).
	NetworkVerdictExit = 1
	// TelemetryPortVerdictExit says that those are as they must be, and that
	// its last line is its verdict on the telemetry port
	// (TelemetryPortVerdict).
	TelemetryPortVerdictExit = 3
)

// Reach is what the check-network step found when it dialled one address.
type Reach struct {
	// Address is the host:port dialled, empty when the pod could not name it.
	Address string
	// Connected is true when a connection opened.
	Connected bool
	// Err says why no connection opened.
	Err string
}

// NetworkVerdict is the network policy check's verdict on what the pod of a
// check Job reached, empty while the cluster limits it as the Job network
// policy says: the pod reached the worker's file port (file), and neither the
// Kubernetes API server (apiServer) nor the worker's status port (status).
// Otherwise it names every address the pod reached that it must not, then the
// file port when the pod could not reach it, joined by "; ".
func NetworkVerdict(file, apiServer, status Reach) string {
	var problems, reached []string
	if apiServer.Address == "" {
		problems = append(problems, "the check Job's pod names no Kubernetes API server (KUBERNETES_SERVICE_HOST and "+
			"KUBERNETES_SERVICE_PORT), so the check cannot try it")
	} else if apiServer.Connected {
		reached = append(reached, "the Kubernetes API server at "+apiServer.Address)
	}
	if status.Connected {
		reached = append(reached, "the worker's status port at "+status.Address)
	}
	if len(reached) > 0 {
		which := "that address"
		if len(reached) > 1 {
			which = "those addresses"
		}
		problems = append([]string{"a Job pod reached " + strings.Join(reached, " and ") +
			": this cluster does not enforce network policies, the worker's namespace has no Job network policy, or a destination of " +
			"the Job network policy holds " + which}, problems...)
	}
	if !file.Connected {
		problems = append(problems, "a Job pod cannot reach the worker's file port at "+file.Address+" ("+file.Err+
			"), which every Job's staging needs: the Job network policy, or the cluster's DNS, keeps Job pods from it")
	}
	return strings.Join(problems, "; ")
}

// telemetryPortUnreached opens the line that TelemetryPortVerdict writes, by which
// TelemetryPortProblem finds it.
const telemetryPortUnreached = "a Job pod cannot reach the worker's telemetry port at "

// TelemetryPortVerdict is the check-network step's verdict on the worker's
// telemetry port, empty when the pod reached it. The step prints it in a line of
// its own before the verdict on the other addresses.
func TelemetryPortVerdict(telemetry Reach) string {
	if telemetry.Connected {
		return ""
	}
	return telemetryPortUnreached + telemetry.Address + " (" + telemetry.Err + "), so continuo shows less of what the nodes do: " +
		"the Job network policy, the worker's own network policy, or the cluster's DNS, keeps Job pods from it"
}

// TelemetryPortProblem is why the pod of the network policy check's Job could
// not reach the worker's telemetry port, given how the Job ended, empty when it
// could. tried is false when the step did not come to try it.
func TelemetryPortProblem(o JobOutcome) (problem string, tried bool) {
	c, ok := o.Container(networkContainer)
	if o.Problem != "" || !ok || c.Waiting != "" || !c.Ended {
		return "", false
	}
	switch c.ExitCode {
	case 0:
		return "", true
	case NetworkVerdictExit, TelemetryPortVerdictExit:
		for line := range strings.Lines(c.Message) {
			if strings.HasPrefix(line, telemetryPortUnreached) {
				return bounded(strings.TrimSpace(line), maxProblemBytes), true
			}
		}
		return "", c.ExitCode == NetworkVerdictExit
	}
	return "", false
}

// NetworkProblem is why the network policy check failed, given how its Job
// ended: the verdict the container printed last (NetworkVerdict), or why the
// Job did not run to its end. It is empty when every address the check judges is
// as it must be, whether or not the pod reached the telemetry port
// (TelemetryPortProblem).
func NetworkProblem(o JobOutcome) string {
	const job = "the network policy check's Job "
	if o.Problem != "" {
		return job + o.Problem
	}
	c, ok := o.Container(networkContainer)
	if !ok {
		return job + "ran no container " + networkContainer
	}
	if c.Waiting == "" && c.Ended && c.ExitCode == NetworkVerdictExit {
		if said := messageOf(c.Message); said != "" {
			return bounded(said, maxProblemBytes)
		}
	}
	if c.Waiting == "" && c.Ended && c.ExitCode == TelemetryPortVerdictExit {
		return ""
	}
	if problem := failure(c); problem != "" {
		return job + "did not run to its end: " + problem
	}
	return ""
}

// NetworkPolicyOff is the result of the network policy check while the
// worker's settings say the install puts no Job network policy in its
// namespace (WORKER_JOB_NETWORK_POLICY off).
func NetworkPolicyOff() Result {
	return Off(model.WorkerCheckNetworkPolicy, "switched off: the install puts no Job network policy in the worker's namespace "+
		"(WORKER_JOB_NETWORK_POLICY is off), so nothing limits what a Job pod reaches")
}
