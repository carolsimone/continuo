package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/topologyartifact"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// jobServiceAccount is the ServiceAccount every Job pod runs under
	// (tests/e2e/k8s/job-service-account.yaml, JOB_SERVICE_ACCOUNT).
	jobServiceAccount = "continuo-job"

	// podTokenAudience is the audience of the pod token, the one token a
	// task's pod holds: continuo's worker, and not the Kubernetes API.
	podTokenAudience = "continuo-worker" //nolint:gosec // G101: whom the token is for, no credential

	// restrictedTable is the default topology's node whose pod the Job-pod
	// test inspects: a model that succeeds whenever its pod starts.
	restrictedTable = "ftable_a"

	// namedUserTable is a python node the named-user test adds to the default
	// topology. Its image is the named-user image (namedUserImage), so no
	// attempt of it reaches a container and no project needs a script of it.
	namedUserTable = "named_user_probe"
	// namedUserSchedule is that node's schedule and nothing else's.
	namedUserSchedule = "e2e-named-user"
)

// k8sJobPod is the part of a Job pod the Job-pod test reads.
type k8sJobPod struct {
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		ServiceAccountName           string `json:"serviceAccountName"`
		AutomountServiceAccountToken *bool  `json:"automountServiceAccountToken"`
		Volumes                      []struct {
			Name      string `json:"name"`
			Projected *struct {
				Sources []struct {
					ServiceAccountToken *struct {
						Audience string `json:"audience"`
					} `json:"serviceAccountToken"`
				} `json:"sources"`
			} `json:"projected"`
		} `json:"volumes"`
		InitContainers []k8sJobContainer `json:"initContainers"`
		Containers     []k8sJobContainer `json:"containers"`
	} `json:"spec"`
	Status struct {
		Phase string `json:"phase"`
	} `json:"status"`
}

// k8sJobContainer is the part of a Job pod's container the Job-pod test reads.
type k8sJobContainer struct {
	Name         string `json:"name"`
	WorkingDir   string `json:"workingDir"`
	VolumeMounts []struct {
		Name string `json:"name"`
	} `json:"volumeMounts"`
	SecurityContext *struct {
		RunAsNonRoot             *bool `json:"runAsNonRoot"`
		AllowPrivilegeEscalation *bool `json:"allowPrivilegeEscalation"`
		ReadOnlyRootFilesystem   *bool `json:"readOnlyRootFilesystem"`
		Capabilities             *struct {
			Drop []string `json:"drop"`
		} `json:"capabilities"`
		SeccompProfile *struct {
			Type string `json:"type"`
		} `json:"seccompProfile"`
	} `json:"securityContext"`
}

// kubectlJSON runs kubectl with args and decodes its JSON output into out.
func kubectlJSON(ctx context.Context, out any, args ...string) error {
	raw, err := exec.CommandContext(ctx, "kubectl", append(args, "-o", "json")...).Output() //nolint:gosec // fixed kubectl verbs and names the tests build
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// TestE2E_JobPods_HoldOnlyThePodTokenAndRunRestricted proves that the pod token
// is the only token a task's pod holds and that the pod runs under Kubernetes'
// Restricted settings, as the cluster admitted it:
//
//	StartSingleNodeRun(ftable_a) → its Job's pod runs dbt and succeeds
//	→ the pod runs under the Job ServiceAccount with no token for the Kubernetes
//	  API mounted, and its one projected volume is a token for continuo's
//	  worker, which its main container mounts and no other container does
//	→ every container drops every capability, sets allowPrivilegeEscalation
//	  false, carries the RuntimeDefault seccomp profile and runAsNonRoot, sets no
//	  working folder and has a read-only root filesystem
//	→ the Job ServiceAccount mounts no token, and no RoleBinding or
//	  ClusterRoleBinding names it.
//
// The pod succeeding proves dbt runs on a read-only root filesystem with
// only its scratch folders writable, and that the kubelet wrote the pod token,
// without which it starts no container of the pod.
func TestE2E_JobPods_HoldOnlyThePodTokenAndRunRestricted(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// Topology (2m) + one dbt run on a cold stack (5m), with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")
	waitForRunControllerLiveRelease(t, ctx, clients, seedTopology(t, ctx, clients))

	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName:    "service-1",
		SchemaName:     seedSchemaName,
		TableName:      restrictedTable,
		MetadataSource: "latest",
	})
	require.NoError(t, err, "StartSingleNodeRun(%s)", restrictedTable)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "StartSingleNodeRun must return the run's id")
	defer cleanupSingleNodeRun(t, ctx, clients, runID, resp.ScheduleName)
	taskID := taskOfRun(t, ctx, clients, runID, restrictedTable)

	ended := waitForTaskEnded(t, ctx, clients, taskID, restrictedTable, 5*time.Minute)
	require.Equal(t, "succeeded", ended.status, "dbt runs on a read-only root filesystem with its scratch folders")

	var pods struct {
		Items []k8sJobPod `json:"items"`
	}
	require.NoError(t, kubectlJSON(ctx, &pods, "get", "pods", "-n", "default", "-l", "task-id="+taskID.String()))
	require.NotEmpty(t, pods.Items, "the pod of %s's attempt stays until its Job's TTL passes", restrictedTable)
	for _, pod := range pods.Items {
		assert.Equal(t, "Succeeded", pod.Status.Phase, pod.Metadata.Name)
		assert.Equal(t, jobServiceAccount, pod.Spec.ServiceAccountName, pod.Metadata.Name)
		if assert.NotNil(t, pod.Spec.AutomountServiceAccountToken, pod.Metadata.Name) {
			assert.False(t, *pod.Spec.AutomountServiceAccountToken, "%s mounts the ServiceAccount token", pod.Metadata.Name)
		}
		var projected []string
		for _, v := range pod.Spec.Volumes {
			assert.False(t, strings.HasPrefix(v.Name, "kube-api-access"), "%s carries the token volume %s", pod.Metadata.Name, v.Name)
			if v.Projected == nil {
				continue
			}
			projected = append(projected, v.Name)
			if assert.Len(t, v.Projected.Sources, 1, "%s: volume %s", pod.Metadata.Name, v.Name) &&
				assert.NotNil(t, v.Projected.Sources[0].ServiceAccountToken, "%s: volume %s", pod.Metadata.Name, v.Name) {
				assert.Equal(t, podTokenAudience, v.Projected.Sources[0].ServiceAccountToken.Audience, "%s: volume %s", pod.Metadata.Name, v.Name)
			}
		}
		assert.Len(t, projected, 1, "%s: the pod token is its one projected volume", pod.Metadata.Name)
		var holders []string
		for _, c := range append(append([]k8sJobContainer{}, pod.Spec.InitContainers...), pod.Spec.Containers...) {
			what := pod.Metadata.Name + ": container " + c.Name
			for _, m := range c.VolumeMounts {
				if slices.Contains(projected, m.Name) {
					holders = append(holders, c.Name)
				}
			}
			assert.Empty(t, c.WorkingDir, what)
			sc := c.SecurityContext
			if !assert.NotNil(t, sc, what) {
				continue
			}
			assert.True(t, sc.RunAsNonRoot != nil && *sc.RunAsNonRoot, "%s: runAsNonRoot", what)
			assert.True(t, sc.AllowPrivilegeEscalation != nil && !*sc.AllowPrivilegeEscalation, "%s: allowPrivilegeEscalation", what)
			assert.True(t, sc.ReadOnlyRootFilesystem != nil && *sc.ReadOnlyRootFilesystem, "%s: readOnlyRootFilesystem", what)
			assert.True(t, sc.Capabilities != nil && len(sc.Capabilities.Drop) == 1 && sc.Capabilities.Drop[0] == "ALL", "%s: capabilities", what)
			assert.True(t, sc.SeccompProfile != nil && sc.SeccompProfile.Type == "RuntimeDefault", "%s: seccompProfile", what)
		}
		if assert.Len(t, pod.Spec.Containers, 1, pod.Metadata.Name) {
			assert.Equal(t, []string{pod.Spec.Containers[0].Name}, holders, "%s: the containers that mount the pod token", pod.Metadata.Name)
		}
	}

	var account struct {
		AutomountServiceAccountToken *bool `json:"automountServiceAccountToken"`
	}
	require.NoError(t, kubectlJSON(ctx, &account, "get", "serviceaccount", jobServiceAccount, "-n", "default"))
	require.NotNil(t, account.AutomountServiceAccountToken)
	assert.False(t, *account.AutomountServiceAccountToken, "the Job ServiceAccount mounts no token")

	var bindings struct {
		Items []struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Subjects []struct {
				Kind      string `json:"kind"`
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"subjects"`
		} `json:"items"`
	}
	require.NoError(t, kubectlJSON(ctx, &bindings, "get", "rolebindings,clusterrolebindings", "--all-namespaces"))
	require.NotEmpty(t, bindings.Items, "the cluster holds the bindings of its own components")
	for _, b := range bindings.Items {
		for _, s := range b.Subjects {
			assert.False(t, s.Kind == "ServiceAccount" && s.Name == jobServiceAccount && s.Namespace == "default",
				"%s %s binds the Job ServiceAccount", b.Kind, b.Metadata.Name)
		}
	}
	t.Logf("✅ %s ran under %s with the pod token alone, Restricted settings and a read-only root filesystem", restrictedTable, jobServiceAccount)
}

// TestE2E_StartFailure_AnImageWhoseUserIsANameFailsToStart proves that an
// image whose user is a name cannot run, and that its attempt says why:
//
//	named_user_probe's image names its user "continuo", not a number
//	→ StartSingleNodeRun → the kubelet refuses its container under
//	  runAsNonRoot, since it cannot check a user name is not root
//	  (CreateContainerConfigError)
//	→ the worker deletes the Job, and execution-controller reports the attempt
//	  failed (start, image_user) with a message that names the user and says to name
//	  it by number
//	→ run-controller retries it like any start failure until the task's
//	  budget is spent, and the run fails.
func TestE2E_StartFailure_AnImageWhoseUserIsANameFailsToStart(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	// Topology (2m) + max_retries + 1 refused starts (5m) + the run's
	// finalization, with headroom.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)

	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	cleanupTestData(t, ctx, clients, "single-node-run")

	// The default topology plus the python node whose image names its user.
	// The default topology is announced again at the end, so no later test
	// sees the node.
	nodes, schedules := e2eTopology(t, ctx, clients)
	nodes = append(nodes, topologyartifact.Node{
		UniqueID:           seedSchemaName + "." + namedUserTable,
		SchemaName:         seedSchemaName,
		TableName:          namedUserTable,
		ResolvedRelationID: seedSchemaName + "." + namedUserTable,
		ProjectName:        "svc-py-named-user-e2e",
		NodeType:           string(model.NodeTypePythonNode),
		ImageTag:           namedUserImage(t),
		ImageDigest:        recordedJobImage(t, "continuo-e2e-named-user:latest").Digest(),
		Schedule:           namedUserSchedule,
		UpstreamUniqueIDs:  []string{},
	})
	announced := announceTopology(t, ctx, "e2e-named-user-"+uuid.NewString()[:8], nodes)
	defer func() {
		restoreCtx, restoreCancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer restoreCancel()
		waitForRunControllerLiveRelease(t, restoreCtx, clients, seedTopology(t, restoreCtx, clients))
	}()
	waitForAnnouncedTopology(t, ctx, clients, announced, append(schedules, namedUserSchedule))
	waitForRunControllerLiveRelease(t, ctx, clients, announced)

	resp, err := clients.runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{RequestId: uuid.NewString(),
		ProjectName:    "svc-py-named-user-e2e",
		SchemaName:     seedSchemaName,
		TableName:      namedUserTable,
		MetadataSource: "latest",
	})
	require.NoError(t, err, "StartSingleNodeRun(%s)", namedUserTable)
	runID, err := uuid.Parse(resp.RunId)
	require.NoError(t, err, "StartSingleNodeRun must return the run's id")
	defer cleanupSingleNodeRun(t, ctx, clients, runID, resp.ScheduleName)
	taskID := taskOfRun(t, ctx, clients, runID, namedUserTable)

	ended := waitForTaskEnded(t, ctx, clients, taskID, namedUserTable, 8*time.Minute)
	want := make([]string, 0, ended.maxRetries+1)
	for n := 0; n <= ended.maxRetries; n++ {
		want = append(want, fmt.Sprintf("%d:failed:%s:%s", n, model.FailureClassStart, model.FailureReasonImageUser))
	}
	require.Equal(t, want, ended.attempts, "every attempt the budget allows is refused for its image's user")
	require.Equal(t, "failed", ended.status)

	var message string
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &message,
		`SELECT coalesce(error_message, '') FROM task_attempts WHERE task_id = $1 AND attempt = 0`, taskID))
	assert.Contains(t, message, `the image of container python-job names its user "continuo" by name, so Kubernetes cannot check that it is not root`)
	assert.Contains(t, message, "name the user by number, a number other than 0, in the image (for example USER 1000)")
	verifySchedulerFailed(t, ctx, clients, runID)
	t.Logf("✅ %s failed every attempt as %s: %s", namedUserTable, model.FailureReasonImageUser, message)
}
