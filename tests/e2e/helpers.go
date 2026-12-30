package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"
)

// verifyComponentsHealthy checks the health endpoints of the components the
// tests reach directly, each a docker-compose container.
func verifyComponentsHealthy(t *testing.T) {
	composeComponents := []string{
		"http://run-controller:8082/health",
		"http://catalog:8087/health",
		"http://execution-controller:8084/health",
	}

	for _, url := range composeComponents {
		resp, err := http.Get(url) //nolint:gosec // url is one of the fixed composeComponents literals above, not external input
		require.NoError(t, err, "Failed to reach component: %s", url)
		require.Equal(t, http.StatusOK, resp.StatusCode, "Component unhealthy: %s", url)
		_ = resp.Body.Close()
	}
	t.Log("✅ All components healthy (docker-compose)")
}

// verifyK8sAvailable checks if kubectl can reach the cluster
func verifyK8sAvailable(t *testing.T, ctx context.Context) {
	cmd := exec.CommandContext(ctx, "kubectl", "cluster-info")
	err := cmd.Run()
	require.NoError(t, err, "kubectl cannot reach cluster - is kind running?")
	t.Log("✅ Kubernetes cluster available")
}

// pollUntil polls a condition until it succeeds or times out.
// It logs a progress message every 30 seconds so long-running polls are visible.
func pollUntil(
	t *testing.T,
	ctx context.Context,
	timeout time.Duration,
	interval time.Duration,
	condition func() (bool, error),
	timeoutMsg string,
) {
	t.Helper()
	pollUntilDescribed(t, ctx, timeout, interval, condition, func() string { return timeoutMsg })
}

// pollUntilDescribed is pollUntil with a message built when it is printed, so
// a timeout can name what the condition last observed.
func pollUntilDescribed(
	t *testing.T,
	ctx context.Context,
	timeout time.Duration,
	interval time.Duration,
	condition func() (bool, error),
	describe func() string,
) {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	start := time.Now()
	progressInterval := 30 * time.Second
	lastProgress := time.Now()

	for {
		select {
		case <-deadline:
			t.Fatalf("%s (waited %s)", describe(), timeout)
		case <-ticker.C:
			success, err := condition()
			if err != nil {
				t.Logf("Poll condition error (will retry): %v", err)
				continue
			}
			if success {
				return
			}
			if time.Since(lastProgress) >= progressInterval {
				t.Logf("Still waiting... (%.0fs elapsed) — %s", time.Since(start).Seconds(), describe())
				lastProgress = time.Now()
			}
		}
	}
}

// waitForParseCache polls run-controller's task_attempts rows for the given
// schedule's most recently reported attempt until parse_cache equals want
// ("hydrated" or "degraded"). task_attempts has no run_id column of its
// own — it joins through tasks (task_attempts.task_id ->
// tasks.task_id -> tasks.run_id) to scope the query to a
// single run.
// parse_cache_reason (only ever populated alongside "degraded") is polled
// alongside parse_cache and logged on every change and in the timeout failure
// message, so a degrade's cause is visible in CI output without a manual DB
// query. This does not use the shared pollUntil helper: pollUntil's
// timeoutMsg is a plain string evaluated once at the call site, before any
// polling happens, so it cannot carry the last-observed reason — that is
// only known once polling has run. It returns the reason it saw with want.
func waitForParseCache(t *testing.T, ctx context.Context, db *sqlx.DB, scheduleID uuid.UUID, want string, timeout time.Duration) string {
	t.Helper()
	deadline := time.After(timeout)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	start := time.Now()
	progressInterval := 30 * time.Second
	lastProgress := time.Now()
	var last, lastReason sql.NullString

	for {
		select {
		case <-deadline:
			t.Fatalf("parse_cache never became %q for schedule %s (last observed: parse_cache=%q parse_cache_reason=%q)",
				want, scheduleID, last.String, lastReason.String)
		case <-ticker.C:
			var got, reason sql.NullString
			err := db.QueryRowx(`
				SELECT a.parse_cache, a.parse_cache_reason
				  FROM task_attempts a
				  JOIN tasks t ON t.task_id = a.task_id
				 WHERE t.run_id = $1
				 ORDER BY a.last_report_at DESC NULLS LAST
				 LIMIT 1`, scheduleID).Scan(&got, &reason)
			if err != nil {
				if err == sql.ErrNoRows {
					// No task_attempts row written yet — keep polling.
					continue
				}
				t.Logf("Poll condition error (will retry): %v", err)
				continue
			}
			if got != last || reason != lastReason {
				t.Logf("parse_cache for schedule %s: %q (reason=%q)", scheduleID, got.String, reason.String)
				last = got
				lastReason = reason
			}
			if got.Valid && got.String == want {
				t.Logf("✅ parse_cache=%q for schedule %s", want, scheduleID)
				return reason.String
			}
			if time.Since(lastProgress) >= progressInterval {
				t.Logf("Still waiting... (%.0fs elapsed) — parse_cache never became %q for schedule %s (last observed: parse_cache=%q parse_cache_reason=%q)",
					time.Since(start).Seconds(), want, scheduleID, last.String, lastReason.String)
				lastProgress = time.Now()
			}
		}
	}
}

// containsAll checks if slice contains all elements
func containsAll(slice, elements []string) bool {
	elementMap := make(map[string]bool)
	for _, elem := range elements {
		elementMap[elem] = false
	}
	for _, item := range slice {
		if _, exists := elementMap[item]; exists {
			elementMap[item] = true
		}
	}
	for _, found := range elementMap {
		if !found {
			return false
		}
	}
	return true
}

// k8sJob is one Job of kubectl get jobs JSON output.
type k8sJob struct {
	Metadata struct {
		Name              string            `json:"name"`
		UID               string            `json:"uid"`
		Labels            map[string]string `json:"labels"`
		Annotations       map[string]string `json:"annotations"`
		CreationTimestamp time.Time         `json:"creationTimestamp"`
		DeletionTimestamp *time.Time        `json:"deletionTimestamp"`
	} `json:"metadata"`
	Status struct {
		Succeeded  int `json:"succeeded"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
	} `json:"status"`
	Spec struct {
		ActiveDeadlineSeconds   *int64 `json:"activeDeadlineSeconds"`
		TTLSecondsAfterFinished *int64 `json:"ttlSecondsAfterFinished"`
		Template                struct {
			Spec struct {
				// ActiveDeadlineSeconds is the deadline of the Job's pod, which
				// Kubernetes counts from the moment the pod is on a machine.
				ActiveDeadlineSeconds *int64 `json:"activeDeadlineSeconds"`
				InitContainers        []struct {
					Name    string   `json:"name"`
					Image   string   `json:"image"`
					Command []string `json:"command"`
				} `json:"initContainers"`
				Containers []struct {
					Name    string   `json:"name"`
					Image   string   `json:"image"`
					Command []string `json:"command"`
					Env     []struct {
						Name  string `json:"name"`
						Value string `json:"value"`
					} `json:"env"`
					Resources struct {
						Requests map[string]string `json:"requests"`
						Limits   map[string]string `json:"limits"`
					} `json:"resources"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
}

// finished reports whether the Job is terminal: Kubernetes marked it Complete
// or Failed, so it runs no further pod.
func (j k8sJob) finished() bool {
	for _, c := range j.Status.Conditions {
		if (c.Type == "Complete" || c.Type == "Failed") && c.Status == "True" {
			return true
		}
	}
	return false
}

// k8sJobList represents kubectl get jobs JSON output
type k8sJobList struct {
	Items []k8sJob `json:"items"`
}

// getK8sJobs retrieves jobs from k8s cluster
func getK8sJobs(ctx context.Context, labelSelector string) (*k8sJobList, error) {
	cmd := exec.CommandContext(ctx, "kubectl", "get", "jobs", //nolint:gosec // labelSelector is built by the tests from fixed label keys and values they generate or read from run-controller, not external input
		"-n", "default",
		"-l", labelSelector,
		"-o", "json")
	output, err := cmd.Output()
	if err != nil {
		return nil, err
	}

	var jobList k8sJobList
	if err := json.Unmarshal(output, &jobList); err != nil {
		return nil, err
	}
	return &jobList, nil
}

// getK8sJob reads the Job of the name, or reports that it is gone.
func getK8sJob(ctx context.Context, name string) (k8sJob, bool, error) {
	out, err := exec.CommandContext(ctx, "kubectl", "get", "job", name, "-n", "default", "--ignore-not-found", "-o", "json").Output() //nolint:gosec // the Job's name is one the test read from execution-controller or Kubernetes
	if err != nil {
		return k8sJob{}, false, err
	}
	if len(bytes.TrimSpace(out)) == 0 {
		return k8sJob{}, false, nil
	}
	var job k8sJob
	if err := json.Unmarshal(out, &job); err != nil {
		return k8sJob{}, false, err
	}
	return job, true, nil
}

// kubectlApply applies the manifest in the default namespace.
func kubectlApply(ctx context.Context, manifest []byte) (string, error) {
	cmd := exec.CommandContext(ctx, "kubectl", "apply", "-n", "default", "-f", "-")
	cmd.Stdin = bytes.NewReader(manifest)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// k8sPodList is the part of kubectl get pods JSON output the tests read.
type k8sPodList struct {
	Items []k8sPod `json:"items"`
}

// k8sPod is the part of a pod the tests read.
type k8sPod struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		// NodeName is the machine Kubernetes gave the pod; "" until then.
		NodeName string `json:"nodeName"`
	} `json:"spec"`
	Status struct {
		Phase string `json:"phase"`
		// Reason says why Kubernetes ended the pod, such as DeadlineExceeded;
		// "" for a pod whose containers ended by themselves.
		Reason     string `json:"reason"`
		Conditions []struct {
			Type               string    `json:"type"`
			Status             string    `json:"status"`
			LastTransitionTime time.Time `json:"lastTransitionTime"`
		} `json:"conditions"`
		// StartTime is when the kubelet accepted the pod, before any of its
		// containers started; nil until then.
		StartTime             *time.Time           `json:"startTime"`
		InitContainerStatuses []k8sContainerStatus `json:"initContainerStatuses"`
		ContainerStatuses     []k8sContainerStatus `json:"containerStatuses"`
	} `json:"status"`
}

// onMachineSince returns when Kubernetes gave the pod a machine, or false
// while it has none.
func (p k8sPod) onMachineSince() (time.Time, bool) {
	for _, c := range p.Status.Conditions {
		if c.Type == "PodScheduled" && c.Status == "True" {
			return c.LastTransitionTime, true
		}
	}
	return time.Time{}, false
}

// k8sContainerStatus is the part of a pod's container status the tests read:
// whether the container runs, and when it ran, once it has terminated.
type k8sContainerStatus struct {
	Name  string `json:"name"`
	State struct {
		Running *struct {
			StartedAt time.Time `json:"startedAt"`
		} `json:"running"`
		Terminated *struct {
			StartedAt  time.Time `json:"startedAt"`
			FinishedAt time.Time `json:"finishedAt"`
		} `json:"terminated"`
	} `json:"state"`
}

// getK8sPods lists the pods matching labelSelector in the namespace the Jobs
// run in, those being deleted included.
func getK8sPods(ctx context.Context, labelSelector string) (*k8sPodList, error) {
	cmd := exec.CommandContext(ctx, "kubectl", "get", "pods", //nolint:gosec // labelSelector is built by the tests from fixed label keys and values they read from run-controller, not external input
		"-n", "default",
		"-l", labelSelector,
		"-o", "json")
	output, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var podList k8sPodList
	if err := json.Unmarshal(output, &podList); err != nil {
		return nil, err
	}
	return &podList, nil
}

// attemptLabel returns the attempt number execution-controller labels a Job
// and its pods with, or -1 when the label is absent or not a number.
func attemptLabel(labels map[string]string) int {
	n, err := strconv.Atoi(labels["attempt"])
	if err != nil {
		return -1
	}
	return n
}

// waitForAttemptJob waits until the Job of attempt n of taskID exists and
// returns it.
func waitForAttemptJob(t *testing.T, ctx context.Context, taskID uuid.UUID, n int, timeout time.Duration) k8sJob {
	t.Helper()
	selector := fmt.Sprintf("task-id=%s,attempt=%d", taskID, n)
	var job k8sJob
	pollUntil(t, ctx, timeout, time.Second, func() (bool, error) {
		jobs, err := getK8sJobs(ctx, selector)
		if err != nil {
			return false, err
		}
		if len(jobs.Items) == 0 {
			return false, nil
		}
		job = jobs.Items[0]
		return true, nil
	}, fmt.Sprintf("Timeout waiting for the Job of attempt %d of task %s", n, taskID))
	t.Logf("Job %s runs attempt %d of task %s (created %s)", job.Metadata.Name, n, taskID, job.Metadata.CreationTimestamp.Format(time.RFC3339))
	return job
}

// jobMachineTimeout returns the machine timeout execution-controller runs with:
// how long a Job may wait, from its creation, until its pod has a machine. It
// is the JOB_MACHINE_TIMEOUT_SECONDS of the execution-controller container
// (docker-compose.yml); a container without it fails the test rather than
// leave it to wait out the component's default.
func jobMachineTimeout(t *testing.T, ctx context.Context) time.Duration {
	t.Helper()
	return containerEnvSeconds(t, ctx, executionControllerContainer, "JOB_MACHINE_TIMEOUT_SECONDS")
}

// jobStartTimeout returns the start timeout execution-controller runs with:
// how long a Job's pod may take, once it has a machine, to start a container.
// It is the JOB_START_TIMEOUT_SECONDS of the execution-controller container
// (docker-compose.yml); a container without it fails the test rather than
// leave it to wait out the component's default.
func jobStartTimeout(t *testing.T, ctx context.Context) time.Duration {
	t.Helper()
	return containerEnvSeconds(t, ctx, executionControllerContainer, "JOB_START_TIMEOUT_SECONDS")
}

// workerJobTTL returns how long the cluster's worker keeps a finished Job once
// execution-controller stored its exit record: the worker Deployment's
// JOB_TTL_SECONDS (tests/e2e/k8s/worker-deployment.yaml).
func workerJobTTL(t *testing.T, ctx context.Context) time.Duration {
	t.Helper()
	return deploymentEnvSeconds(t, ctx, "worker", "JOB_TTL_SECONDS")
}

// deploymentEnvSeconds returns the value a container of the Deployment
// deploymentName, in the default namespace, gives the environment variable
// envName, read as a whole number of seconds; a Deployment that sets none
// fails the test.
func deploymentEnvSeconds(t *testing.T, ctx context.Context, deploymentName, envName string) time.Duration {
	t.Helper()
	out, err := exec.CommandContext(ctx, "kubectl", "get", "deployment", deploymentName, //nolint:gosec // the tests pass fixed Deployment names
		"-n", "default", "-o", "json").Output()
	require.NoError(t, err, "read the %s Deployment", deploymentName)
	var deployment struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Env []struct {
							Name  string `json:"name"`
							Value string `json:"value"`
						} `json:"env"`
					} `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	require.NoError(t, json.Unmarshal(out, &deployment), "decode the %s Deployment", deploymentName)
	for _, c := range deployment.Spec.Template.Spec.Containers {
		for _, e := range c.Env {
			if e.Name != envName {
				continue
			}
			seconds, err := strconv.Atoi(e.Value)
			require.NoError(t, err, "%s=%q is not a whole number of seconds", envName, e.Value)
			return time.Duration(seconds) * time.Second
		}
	}
	require.FailNow(t, fmt.Sprintf("the %s Deployment sets no %s", deploymentName, envName))
	return 0
}

// queryRunKind returns runs.kind for a run identified by
// its run_id.
func queryRunKind(t *testing.T, db *sqlx.DB, scheduleID uuid.UUID) string {
	t.Helper()
	var kind string
	require.NoError(t, db.GetContext(context.Background(), &kind,
		`SELECT kind FROM runs WHERE run_id = $1`, scheduleID))
	return kind
}

// queryRunOperation returns runs.operation for a run: run, test,
// build or full_refresh.
func queryRunOperation(t *testing.T, clients *testClients, runID uuid.UUID) string {
	t.Helper()
	var operation string
	require.NoError(t, clients.runControllerDB.GetContext(context.Background(), &operation,
		`SELECT operation FROM runs WHERE run_id = $1`, runID))
	return operation
}

// queryRunSourceRunID returns runs.source_run_id for a run, or ""
// when the run has no source run.
func queryRunSourceRunID(t *testing.T, clients *testClients, runID uuid.UUID) string {
	t.Helper()
	var source *string
	require.NoError(t, clients.runControllerDB.GetContext(context.Background(), &source,
		`SELECT source_run_id::text FROM runs WHERE run_id = $1`, runID))
	if source == nil {
		return ""
	}
	return *source
}

// countRunsOfKind counts the runs rows of kind.
func countRunsOfKind(t *testing.T, clients *testClients, kind string) int {
	t.Helper()
	var n int
	require.NoError(t, clients.runControllerDB.GetContext(context.Background(), &n,
		`SELECT count(*) FROM runs WHERE kind = $1`, kind))
	return n
}

// queryFirstTaskImageTag returns the image_tag of any tasks row
// of the given run, so assertions can verify the per-task image is
// populated after a successful run.
func queryFirstTaskImageTag(t *testing.T, db *sqlx.DB, scheduleID uuid.UUID) string {
	t.Helper()
	var imageTag string
	require.NoError(t, db.GetContext(context.Background(), &imageTag,
		`SELECT image_tag FROM tasks WHERE run_id = $1 LIMIT 1`, scheduleID))
	return imageTag
}

// ftableBuiltFromProdRelations are the production relations that the release
// checks of the ftable_* tests build from their production shape rather than
// from their code (VALIDATION_OP=build_from_prod: "CREATE TABLE
// <candidate>.<table> AS SELECT * FROM <prod_schema>.<table> WHERE 1=0"). A
// check builds that way each table a node it rebuilds reads: ftable_c for its readers
// (ftable_d, ftable_e, ftable_k, ftable_u), ftable_d for ftable_f, ftable_a
// for ftable_g, and ftable_a and ftable_b for ftable_c when a check rebuilds
// it. A stack that has never run the ftable_* schedules holds none of them,
// and the release is rejected upstream_build_from_prod_failed instead of
// failing where the test expects.
//
// Each is declared with a single `id integer` column because that is the only
// column their readers select (dbt/projects/service-3/models/ftable_c.sql:
// "SELECT a.id FROM e2e_schema.ftable_a a LEFT JOIN e2e_schema.ftable_b b ON
// a.id = b.id"; ftable_d, ftable_e, ftable_k and ftable_u select c.id from
// ftable_c; ftable_f reads d.id from ftable_d).
var ftableBuiltFromProdRelations = []ownedRelation{
	{"e2e_schema.ftable_a", "service-1"}, {"e2e_schema.ftable_b", "service-1"},
	{"e2e_schema.ftable_c", "service-3"}, {"e2e_schema.ftable_d", "service-2"},
}

// ownedRelation is a warehouse relation and the project whose login owns it,
// the login whose Jobs build it and may replace it.
type ownedRelation struct {
	Relation string
	Project  string
}

// warehouseEngine is the warehouse engine the stack was set up for
// (scripts/lib/warehouse-engine.sh).
func warehouseEngine() string { return getEnv("WAREHOUSE_ENGINE", "postgres") }

// warehouseLoginOf is the warehouse login of project, as
// tests/e2e/warehouse-logins.sh names it.
func warehouseLoginOf(project string) string {
	return "continuo_wh_" + strings.ReplaceAll(project, "-", "_")
}

// createAs runs statement in the warehouse as role, which then owns what it
// creates: a project's login for one of its tables, continuo_warehouse for one
// no project builds. The role holds only for statement's transaction.
func createAs(t *testing.T, ctx context.Context, db *sqlx.DB, role, statement string) {
	t.Helper()
	tx, err := db.BeginTxx(ctx, nil)
	require.NoError(t, err, "begin a transaction as %s", role)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `SELECT set_config('role', $1, true)`, role)
	require.NoError(t, err, "act as %s", role)
	_, err = tx.ExecContext(ctx, statement)
	require.NoError(t, err, "%s as %s", statement, role)
	require.NoError(t, tx.Commit(), "%s as %s", statement, role)
}

// ensureBuiltFromProdRelations creates each relation that is not already in the
// warehouse as a table with one `id integer` column, owned by its project's
// login, so a release check that builds it from production finds it and that
// project's Jobs may replace it, and returns a cleanup that drops only
// the ones this call created. A stack where an earlier run built them keeps
// that run's tables untouched. Call it before posting the release, and defer
// the cleanup in the test function so it runs while the pool is open.
func ensureBuiltFromProdRelations(t *testing.T, ctx context.Context, clients *testClients, relations []ownedRelation) func() {
	t.Helper()
	createAs(t, ctx, clients.dbtDB, "continuo_warehouse", `CREATE SCHEMA IF NOT EXISTS e2e_schema`)

	var created []string
	for _, rel := range relations {
		var exists bool
		err := clients.dbtDB.GetContext(ctx, &exists, `SELECT to_regclass($1) IS NOT NULL`, rel.Relation)
		require.NoError(t, err, "check existence of %s", rel.Relation)
		if exists {
			continue
		}
		createAs(t, ctx, clients.dbtDB, warehouseLoginOf(rel.Project), fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id integer)`, rel.Relation))
		created = append(created, rel.Relation)
	}

	return func() {
		if len(created) == 0 {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, rel := range created {
			if _, err := clients.dbtDB.ExecContext(cleanupCtx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, rel)); err != nil {
				t.Errorf("cleanup: drop %s: %v", rel, err)
			}
		}
	}
}
