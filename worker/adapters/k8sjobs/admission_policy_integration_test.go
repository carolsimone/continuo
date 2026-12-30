//go:build integration

package k8sjobs_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	psaapi "k8s.io/pod-security-admission/api"
	psapolicy "k8s.io/pod-security-admission/policy"
)

// chartDir is the chart, seen from this package.
const chartDir = "../../../deploy/continuo"

// policyTemplate is the chart's template of the worker's admission policy.
const policyTemplate = "templates/worker/admission-policy.yaml"

// chartRelease is the release name the tests render the chart under.
const chartRelease = "continuo"

// longestDeadline is the longest deadline, in seconds, of the golden
// settings and of the chart values the tests render the policy with
// (worker.recipes.maxDeadlineSeconds).
const longestDeadline = 698400

// policyValues are the chart values the tests render the admission policy
// with: those that give the worker the golden settings (goldenSettings).
// continuo's own repository is ghcr.io/carolsimone, the team image prefix the
// Docker Hub namespace acme, the one more repository registry.acme.com, the
// longest deadline longestDeadline, the Job ServiceAccount continuo-job (the
// chart's default) and each project's secret roles goldenSecretRoles.
func policyValues(t testing.TB) []string {
	t.Helper()
	return []string{
		"--set", "global.imageRegistry=ghcr.io",
		"--set", "global.imageRepositoryPrefix=carolsimone",
		"--set", "global.teamImagePrefix=acme",
		"--set-json", `worker.recipes.allowedImages=["registry.acme.com"]`,
		"--set", "worker.recipes.maxDeadlineSeconds=" + strconv.Itoa(longestDeadline),
		"--set-json", "worker.secretRoles=" + secretRolesValues(t, goldenSecretRoles),
	}
}

// secretRolesValues is m as the chart's worker.secretRoles writes it: for
// each project, each role's {secret, keys, values} and its api_secret list.
func secretRolesValues(t testing.TB, m secretroles.Map) string {
	t.Helper()
	out := map[string]map[string]any{}
	for project, p := range m {
		roles := map[string]any{}
		for role, mapping := range p.Roles {
			entry := map[string]any{"secret": mapping.Secret}
			if len(mapping.Keys) > 0 {
				keys := map[string]string{}
				for _, k := range mapping.Keys {
					keys[k.Env] = k.Key
				}
				entry["keys"] = keys
			}
			if len(mapping.Values) > 0 {
				values := map[string]string{}
				for _, v := range mapping.Values {
					values[v.Env] = v.Value
				}
				entry["values"] = values
			}
			roles[string(role)] = entry
		}
		if len(p.APISecrets) > 0 {
			roles["api_secret"] = p.APISecrets
		}
		out[project] = roles
	}
	raw, err := json.Marshal(out)
	require.NoError(t, err)
	return string(raw)
}

// renderChart renders the chart with helm, as the release continuo in
// namespace ns, for the Kubernetes version of the test API server, with
// args, and returns what it renders. helm is the real dependency: a test that
// cannot run it does not run.
func renderChart(t testing.TB, ns string, args ...string) []byte {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		testdeps.Unavailable(t, "helm, which renders the chart's admission policy, is not installed: %v", err)
	}
	version := strings.TrimPrefix(apiservertest.KubernetesVersion(t), "v")
	cmd := exec.Command("helm", append([]string{"template", chartRelease, chartDir, "--namespace", ns, "--kube-version", version}, args...)...) //nolint:gosec // G204: helm with the chart of the repository and the tests' own values
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "helm template: %s", stderr.String())
	return out
}

// renderedPolicy is the chart's admission policy and its binding for
// namespace ns, rendered with the golden values and args. The mode is on,
// since the chart of the source tree names continuo's images by tag, and auto
// leaves the policy out of such a chart.
func renderedPolicy(t testing.TB, ns string, args ...string) (*admissionv1.ValidatingAdmissionPolicy, *admissionv1.ValidatingAdmissionPolicyBinding) {
	t.Helper()
	out := renderChart(t, ns, append(append(policyValues(t), "--set", "worker.admissionPolicy.mode=on", "--show-only", policyTemplate), args...)...)
	var policy *admissionv1.ValidatingAdmissionPolicy
	var binding *admissionv1.ValidatingAdmissionPolicyBinding
	for _, doc := range documents(t, out) {
		var head metav1.TypeMeta
		require.NoError(t, json.Unmarshal(doc, &head))
		switch head.Kind {
		case "ValidatingAdmissionPolicy":
			policy = &admissionv1.ValidatingAdmissionPolicy{}
			require.NoError(t, json.Unmarshal(doc, policy))
		case "ValidatingAdmissionPolicyBinding":
			binding = &admissionv1.ValidatingAdmissionPolicyBinding{}
			require.NoError(t, json.Unmarshal(doc, binding))
		default:
			t.Fatalf("%s renders a %s", policyTemplate, head.Kind)
		}
	}
	require.NotNil(t, policy, "%s renders no ValidatingAdmissionPolicy", policyTemplate)
	require.NotNil(t, binding, "%s renders no ValidatingAdmissionPolicyBinding", policyTemplate)
	return policy, binding
}

// documents splits rendered YAML into its documents, each as JSON, leaving
// out the empty ones.
func documents(t testing.TB, rendered []byte) [][]byte {
	t.Helper()
	reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(rendered)))
	var out [][]byte
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return out
		}
		require.NoError(t, err)
		raw, err := k8syaml.ToJSON(doc)
		require.NoError(t, err)
		if string(raw) == "null" || len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		out = append(out, raw)
	}
}

// installPolicy installs the chart's admission policy for namespace ns on the
// test API server, waits until the API server refuses a Job that breaks it in
// ns, and removes the policy when the test ends. It returns the policy's name,
// which every refusal names.
func installPolicy(t testing.TB, ns string, args ...string) string {
	t.Helper()
	admin := apiservertest.Admin(t)
	ctx := context.Background()
	policy, binding := renderedPolicy(t, ns, args...)
	_, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, policy, metav1.CreateOptions{})
	require.NoError(t, err, "the API server refuses the chart's ValidatingAdmissionPolicy")
	t.Cleanup(func() {
		_ = admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Delete(context.Background(), policy.Name, metav1.DeleteOptions{})
	})
	_, err = admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, binding, metav1.CreateOptions{})
	require.NoError(t, err, "the API server refuses the chart's ValidatingAdmissionPolicyBinding")
	t.Cleanup(func() {
		_ = admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(context.Background(), binding.Name, metav1.DeleteOptions{})
	})
	probe := k8sjobs.JobOf(goldenSettingsIn(t, ns), readGoldenRecipe(t, "dbt-run"), goldenAttempt, goldenIntent, goldenNow)
	probe.Spec.Template.Spec.AutomountServiceAccountToken = nil
	require.Eventually(t, func() bool {
		err := dryRun(admin, probe)
		return err != nil && strings.Contains(err.Error(), policy.Name)
	}, 60*time.Second, 200*time.Millisecond, "the API server never enforced the policy %s in %s", policy.Name, ns)
	return policy.Name
}

// goldenSettingsIn are the golden settings with the worker's namespace ns.
func goldenSettingsIn(t testing.TB, ns string) k8sjobs.Settings {
	t.Helper()
	s := goldenSettings(t)
	s.Namespace = ns
	return s
}

// dryRun creates job in its namespace with the client cs as a server-side
// dry run, which runs every admission check and stores nothing, and returns
// the API server's answer.
func dryRun(cs kubernetes.Interface, job *batchv1.Job) error {
	_, err := cs.BatchV1().Jobs(job.Namespace).Create(context.Background(), job, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	return err
}

// policyFixture is a namespace with the chart's admission policy, the
// worker's ServiceAccount bound to the chart's Role, and a client of each.
type policyFixture struct {
	ns     string
	policy string
	worker kubernetes.Interface
	admin  kubernetes.Interface
}

func newPolicyFixture(t testing.TB) policyFixture {
	t.Helper()
	ns := apiservertest.Namespace("policy")
	cfg := apiservertest.WorkerConfig(t, ns, nil, []string{"continuo-job"}, nil)
	worker, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	name := installPolicy(t, ns)
	return policyFixture{ns: ns, policy: name, worker: worker, admin: apiservertest.Admin(t)}
}

// The chart's admission policy admits every Job the worker builds: the Job of
// each golden recipe (each kind of dbt task, each Python kind, each release
// check leg, each schema Job and the dependents drop, with the worker's stage
// steps) and each check Job of its start-up checks (the images check and every
// Job of the warehouse check), created by the worker's ServiceAccount.
func TestTheAdmissionPolicyAdmitsEveryJobTheWorkerBuilds(t *testing.T) {
	f := newPolicyFixture(t)
	settings := goldenSettingsIn(t, f.ns)
	for _, name := range goldenCases(t) {
		job := k8sjobs.JobOf(settings, readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
		assert.NoError(t, dryRun(f.worker, job), "the Job of the golden recipe %s", name)
	}
	for name, job := range goldenCheckJobs(settings) {
		assert.NoError(t, dryRun(f.worker, job), "the check Job %s", name)
	}
}

// goldenCheckJobs are the check Jobs of the worker's start-up checks, by name: the
// images check's and every one of the warehouse check of the golden logins.
func goldenCheckJobs(settings k8sjobs.Settings) map[string]*batchv1.Job {
	plan := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "worker", Images: goldenImages},
		checks.Logins(goldenSecretRoles))
	checkJobs := map[string]*batchv1.Job{
		"images":           k8sjobs.CheckJobOf(settings, checks.ImagesJob(goldenImages), "worker-check-images", goldenNow),
		"warehouse-create": k8sjobs.CheckJobOf(settings, plan.CreateJob(), "worker-check-create", goldenNow),
		"warehouse-drop":   k8sjobs.CheckJobOf(settings, plan.DropJob(), "worker-check-drop", goldenNow),
	}
	for i := 0; i < plan.Logins(); i++ {
		for _, read := range []bool{false, true} {
			checkJobs[fmt.Sprintf("warehouse-%d-read-%t", i, read)] = k8sjobs.CheckJobOf(settings, plan.LoginJob(i, read),
				fmt.Sprintf("worker-check-login-%d-%t", i, read), goldenNow)
		}
	}
	return checkJobs
}

// Kubernetes gives a container that names a limit and no request a request equal
// to the limit, so the pod of each Job is read back as the API server keeps it:
// a dependents drop and the worker's check Jobs ask for no CPU and no memory in
// any container, so they never wait for room, and every container of every other
// Job asks for some. Every pod has a memory limit in each container and is of the
// class Burstable, which a quota's NotBestEffort scope counts.
func TestADependentsDropAndACheckJobAskKubernetesForNoRoomAndEveryOtherJobForSome(t *testing.T) {
	f := newPolicyFixture(t)
	settings := goldenSettingsIn(t, f.ns)
	jobs := goldenCheckJobs(settings)
	asksForRoom := map[string]bool{}
	for _, name := range goldenCases(t) {
		jobs[name] = k8sjobs.JobOf(settings, readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
		asksForRoom[name] = name != "dependents-drop"
	}
	for name, job := range jobs {
		pod, err := f.admin.CoreV1().Pods(f.ns).Create(context.Background(),
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: job.Spec.Template.Labels}, Spec: job.Spec.Template.Spec},
			metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		require.NoError(t, err, name)
		assert.Equal(t, corev1.PodQOSBurstable, pod.Status.QOSClass, name)
		for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
			assert.Equal(t, asksForRoom[name], !c.Resources.Requests.Cpu().IsZero(), "%s: %s requests %s of CPU", name, c.Name, c.Resources.Requests.Cpu())
			assert.Equal(t, asksForRoom[name], !c.Resources.Requests.Memory().IsZero(), "%s: %s requests %s of memory", name, c.Name, c.Resources.Requests.Memory())
			assert.False(t, c.Resources.Limits.Memory().IsZero(), "%s: %s has a memory limit", name, c.Name)
		}
	}
}

// dbtRunJob is the Job of the golden recipe dbt-run, of project sales, in
// namespace ns, as the worker builds it, then changed by change.
func dbtRunJob(t testing.TB, ns string, change func(*batchv1.Job)) *batchv1.Job {
	t.Helper()
	job := k8sjobs.JobOf(goldenSettingsIn(t, ns), readGoldenRecipe(t, "dbt-run"), goldenAttempt, goldenIntent, goldenNow)
	if change != nil {
		change(job)
	}
	return job
}

// mainContainer is the Job's main container, the dbt-job of the golden
// recipe dbt-run.
func mainContainer(job *batchv1.Job) *corev1.Container {
	return &job.Spec.Template.Spec.Containers[len(job.Spec.Template.Spec.Containers)-1]
}

// digest is a sha256 digest for an image reference.
const digest = "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1"

// notAdmitted is how the admission policy refuses a volume of a kind it does
// not admit, followed by the volume's name.
const notAdmitted = "neither an emptyDir with a sizeLimit, nor a Secret, nor the pod token: "

// workerAudience is the audience of the pod token, continuo's worker, and
// kubernetesAudience the one of a token for the Kubernetes API: its issuer.
const (
	workerAudience     = "continuo-worker"
	kubernetesAudience = "https://kubernetes.default.svc.cluster.local"
)

// tokenFor is the source of a projected volume that holds a ServiceAccount
// token for audience. A token with no audience is one for the Kubernetes API.
func tokenFor(audience string) corev1.VolumeProjection {
	return corev1.VolumeProjection{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: audience, Path: "token"}}
}

// projectedConfigMap is the source of a projected volume that holds a
// ConfigMap.
var projectedConfigMap = corev1.VolumeProjection{ConfigMap: &corev1.ConfigMapProjection{
	LocalObjectReference: corev1.LocalObjectReference{Name: "continuo-config"}}}

// mountProjected gives the Job's main container a projected volume named
// projected, with sources.
func mountProjected(job *batchv1.Job, sources ...corev1.VolumeProjection) {
	spec := &job.Spec.Template.Spec
	spec.Volumes = append(spec.Volumes, corev1.Volume{Name: "projected", VolumeSource: corev1.VolumeSource{
		Projected: &corev1.ProjectedVolumeSource{Sources: sources}}})
	mainContainer(job).VolumeMounts = append(mainContainer(job).VolumeMounts, corev1.VolumeMount{Name: "projected", MountPath: "/var/run/projected"})
}

// The chart's admission policy refuses a Job that breaks one of the worker's
// rules, naming the rule, whoever creates it: the worker's ServiceAccount, or
// an admin who creates the Job by hand.
func TestTheAdmissionPolicyRefusesAJobThatBreaksARuleWhoeverCreatesIt(t *testing.T) {
	f := newPolicyFixture(t)
	cases := []struct {
		name   string
		says   string
		breaks func(*batchv1.Job)
	}{
		{"its pod leaves the token to the ServiceAccount", "mounts a Kubernetes token", func(j *batchv1.Job) {
			j.Spec.Template.Spec.AutomountServiceAccountToken = nil
		}},
		{"its pod mounts the token", "mounts a Kubernetes token", func(j *batchv1.Job) {
			mount := true
			j.Spec.Template.Spec.AutomountServiceAccountToken = &mount
		}},
		{"a token for the Kubernetes API, which a token with no audience is", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, tokenFor(""))
		}},
		{"a token for the Kubernetes API, by its own audience", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, tokenFor(kubernetesAudience))
		}},
		{"a token for another service", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, tokenFor("vault"))
		}},
		{"a projected Secret", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, corev1.VolumeProjection{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "warehouse-sales"}}})
		}},
		{"a projected ConfigMap", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, projectedConfigMap)
		}},
		{"a projected volume with no source", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j)
		}},
		{"the worker's token beside another source", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, tokenFor(workerAudience), projectedConfigMap)
		}},
		{"a token for the Kubernetes API beside the worker's", notAdmitted + "projected", func(j *batchv1.Job) {
			mountProjected(j, tokenFor(workerAudience), tokenFor(""))
		}},
		{"the pod token in an init container", "containers other than the main one mount the pod token: mask-setup", func(j *batchv1.Job) {
			setup := &j.Spec.Template.Spec.InitContainers[0]
			setup.VolumeMounts = append(setup.VolumeMounts, corev1.VolumeMount{Name: recipe.PodTokenVolume, MountPath: "/var/run/token"})
		}},
		{"the pod token in a second container", "containers other than the main one mount the pod token: sidecar", func(j *batchv1.Job) {
			sidecar := mainContainer(j).DeepCopy()
			sidecar.Name = "sidecar"
			j.Spec.Template.Spec.Containers = append(j.Spec.Template.Spec.Containers, *sidecar)
		}},
		{"another ServiceAccount", "runs under the ServiceAccount default, not the Job ServiceAccount continuo-job", func(j *batchv1.Job) {
			j.Spec.Template.Spec.ServiceAccountName = "default"
		}},
		{"no ServiceAccount", "not the Job ServiceAccount continuo-job", func(j *batchv1.Job) {
			j.Spec.Template.Spec.ServiceAccountName = ""
		}},
		{"an image by tag", "images not named by a sha256 digest: acme/sales:1.0", func(j *batchv1.Job) {
			mainContainer(j).Image = "acme/sales:1.0"
		}},
		{"an image with a short digest", "images not named by a sha256 digest: acme/sales@sha256:4be1", func(j *batchv1.Job) {
			mainContainer(j).Image = "acme/sales@sha256:4be1"
		}},
		{"an image from a repository the worker does not allow", "outside the repositories the worker allows (worker.recipes.allowedImages): evil.example.com/sales@", func(j *batchv1.Job) {
			mainContainer(j).Image = "evil.example.com/sales@" + digest
		}},
		{"an official Docker Hub image, outside the namespace acme", "outside the repositories the worker allows (worker.recipes.allowedImages): postgres@", func(j *batchv1.Job) {
			mainContainer(j).Image = "postgres@" + digest
		}},
		{"no deadline", "the Job has no deadline", func(j *batchv1.Job) {
			j.Spec.ActiveDeadlineSeconds = nil
		}},
		{"a deadline of no second", fmt.Sprintf("a deadline of 0 seconds: every Job has one, of 1 to %d seconds", longestDeadline), func(j *batchv1.Job) {
			none := int64(0)
			j.Spec.ActiveDeadlineSeconds = &none
		}},
		{"a deadline over the longest", fmt.Sprintf("a deadline of %d seconds: every Job has one, of 1 to %d seconds", longestDeadline+1, longestDeadline), func(j *batchv1.Job) {
			over := int64(longestDeadline + 1)
			j.Spec.ActiveDeadlineSeconds = &over
		}},
		{"an emptyDir with no size limit", notAdmitted + "parse-cache", func(j *batchv1.Job) {
			j.Spec.Template.Spec.Volumes[0].EmptyDir.SizeLimit = nil
		}},
		{"a hostPath volume", notAdmitted + "host", func(j *batchv1.Job) {
			j.Spec.Template.Spec.Volumes = append(j.Spec.Template.Spec.Volumes, corev1.Volume{Name: "host",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/etc"}}})
		}},
		{"a persistentVolumeClaim volume", notAdmitted + "claim", func(j *batchv1.Job) {
			j.Spec.Template.Spec.Volumes = append(j.Spec.Template.Spec.Volumes, corev1.Volume{Name: "claim",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}})
		}},
		{"a configMap volume", notAdmitted + "settings", func(j *batchv1.Job) {
			j.Spec.Template.Spec.Volumes = append(j.Spec.Template.Spec.Volumes, corev1.Volume{Name: "settings",
				VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "continuo-config"}}}})
		}},
		{"a Secret volume no project maps", "maps to no role of its project sales: worker-identity", func(j *batchv1.Job) {
			j.Spec.Template.Spec.Volumes = append(j.Spec.Template.Spec.Volumes, corev1.Volume{Name: "identity",
				VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "worker-identity"}}})
		}},
		{"envFrom a Secret no project maps", "maps to no role of its project sales: continuo-credentials", func(j *batchv1.Job) {
			mainContainer(j).EnvFrom = append(mainContainer(j).EnvFrom, corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "continuo-credentials"}}})
		}},
		{"a secretKeyRef of a Secret no project maps", "maps to no role of its project sales: worker-registration", func(j *batchv1.Job) {
			mainContainer(j).Env = append(mainContainer(j).Env, corev1.EnvVar{Name: "TOKEN", ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "worker-registration"}, Key: "token"}}})
		}},
		{"an image pull Secret no project maps", "maps to no role of its project sales: regcred", func(j *batchv1.Job) {
			j.Spec.Template.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
		}},
		{"a Secret of another project", "maps to no role of its project sales: warehouse-crm", func(j *batchv1.Job) {
			mainContainer(j).EnvFrom = append(mainContainer(j).EnvFrom, corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "warehouse-crm"}}})
		}},
		{"a Secret on a Job that names no project", "it names no project (continuo-worker/project): ", func(j *batchv1.Job) {
			delete(j.Annotations, projectNote)
		}},
		{"a project the worker's settings do not name", "maps to no role of its project finance: ", func(j *batchv1.Job) {
			j.Annotations[projectNote] = "finance"
		}},
		{"a privileged container", "Restricted settings: privileged containers: dbt-job", func(j *batchv1.Job) {
			privileged := true
			mainContainer(j).SecurityContext.Privileged = &privileged
			mainContainer(j).SecurityContext.AllowPrivilegeEscalation = nil
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for who, cs := range map[string]kubernetes.Interface{"the worker": f.worker, "an admin": f.admin} {
				err := dryRun(cs, dbtRunJob(t, f.ns, c.breaks))
				require.Error(t, err, "created by %s", who)
				assert.Contains(t, err.Error(), f.policy, "created by %s: the refusal is the policy's", who)
				assert.Contains(t, err.Error(), c.says, "created by %s", who)
			}
		})
	}
}

// The admission policy and the worker agree on the deadlines they allow, up to
// the longest the chart gives the worker (WORKER_MAX_DEADLINE_SECONDS): a Job
// whose deadline is exactly that long, or a second, is admitted, and one a
// second longer, or of no second, is refused, by the policy and by the worker
// alike (a recipe it can follow, recipe.Check, that keeps its rules,
// rules.Rules.Check). A Job's deadline is the recipe's machine timeout and its
// deadline together.
func TestTheAdmissionPolicyAndTheWorkerAgreeOnTheDeadlines(t *testing.T) {
	f := newPolicyFixture(t)
	longest, err := strconv.Atoi(workerSetting(t, f.ns, "WORKER_MAX_DEADLINE_SECONDS"))
	require.NoError(t, err)
	require.Equal(t, longestDeadline, longest, "the chart gives the worker the longest deadline of its values")
	worker := rules.Rules{AllowedImages: []string{"acme"}, MaxDeadlineSeconds: longestDeadline}
	for _, c := range []struct {
		machine, deadline uint32
		admitted          bool
	}{
		{0, 1, true}, {0, longestDeadline, true}, {0, 0, false}, {0, longestDeadline + 1, false},
		{3600, longestDeadline - 3600, true}, {3600, longestDeadline - 3599, false},
	} {
		r := recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: "deadline", Kind: recipe.KindTask, MachineTimeoutSeconds: c.machine,
			StartTimeoutSeconds: 60, DeadlineSeconds: c.deadline}, Containers: []recipe.Container{{Name: "c", Image: "acme/sales@" + digest, Profile: recipe.ProfileBase}}}
		built := k8sjobs.JobOf(goldenSettings(t), r, "a-1", 1, time.Now())
		job := dbtRunJob(t, f.ns, func(j *batchv1.Job) { j.Spec.ActiveDeadlineSeconds = built.Spec.ActiveDeadlineSeconds })
		err := dryRun(f.worker, job)
		assert.Equal(t, c.admitted, err == nil, "the policy and %+v: %v", c, err)
		refusal, refused := worker.Check(r, pkgmodel.MaxJobSizes{})
		assert.Equal(t, c.admitted, r.Check() == nil && !refused, "the worker and %+v: %v, %s", c, r.Check(), refusal.Text)
	}
}

// workerSetting is the value of the variable name the chart gives the worker,
// rendered for namespace ns with the golden values and args.
func workerSetting(t testing.TB, ns, name string, args ...string) string {
	t.Helper()
	out := renderChart(t, ns, append(append(policyValues(t), "--show-only", "templates/worker/deployment.yaml"), args...)...)
	for _, doc := range documents(t, out) {
		var d appsv1.Deployment
		require.NoError(t, json.Unmarshal(doc, &d))
		if d.Kind != "Deployment" || d.Name != "worker" {
			continue
		}
		for _, e := range d.Spec.Template.Spec.Containers[0].Env {
			if e.Name == name {
				return e.Value
			}
		}
	}
	t.Fatalf("the chart gives the worker no %s", name)
	return ""
}

// workerAllowedImages is WORKER_ALLOWED_IMAGES as the chart gives it to the
// worker, rendered for namespace ns with the golden values and args.
func workerAllowedImages(t testing.TB, ns string, args ...string) []string {
	t.Helper()
	return strings.Split(workerSetting(t, ns, "WORKER_ALLOWED_IMAGES", args...), ",")
}

// The chart's admission policy reads an image reference as the worker does
// (worker/domain/imageref): for each reference, under the repositories the
// chart lets the worker allow images from, the policy admits a Job that runs
// it exactly when the worker's rules let a recipe run it. Two sets of
// repositories are held to it: the golden ones (continuo's own on ghcr.io,
// the Docker Hub namespace acme and the registry registry.acme.com), and the
// chart's default team image prefix, docker.io/library, with a registry by
// its host and port, localhost alone, Docker Hub by its other name and a
// registry host and path written with capitals and a trailing slash.
func TestTheAdmissionPolicyReadsAnImageAsTheWorkerDoes(t *testing.T) {
	admin := apiservertest.Admin(t)
	sets := map[string][]string{
		"golden": nil,
		"default team prefix": {"--set", "global.teamImagePrefix=", "--set-json",
			`worker.recipes.allowedImages=["localhost:5001","LOCALHOST","index.docker.io/acme","Registry.Example.com:5000/team/"]`},
	}
	images := []string{
		"acme/sales@" + digest, "docker.io/acme/sales@" + digest, "index.docker.io/acme/sales@" + digest,
		"DOCKER.IO/acme/sales@" + digest, "acme/sales:1.0@" + digest, "acme/team/sales@" + digest, "acme@" + digest,
		"docker.io/acme@" + digest, "index.docker.io/acme@" + digest, "acmecorp/sales@" + digest, "acme/Sales@" + digest,
		"ghcr.io/carolsimone@" + digest, "ghcr.io/carolsimone/continuo-dbt@" + digest, "GHCR.IO/carolsimone/continuo-dbt@" + digest,
		"ghcr.io/carolsimonex/x@" + digest, "ghcr.io:443/carolsimone/x@" + digest, "registry.acme.com/crm-python@" + digest,
		"Registry.Acme.Com/crm-python@" + digest, "registry.acme.com:5000/crm-python@" + digest, "registry.acme.com/crm/python@" + digest,
		"my_registry.acme.com/x@" + digest, "localhost/acme/x@" + digest, "LOCALHOST/x@" + digest, "localhost:5001/x@" + digest,
		"localhost:5001/x:latest@" + digest, "localhost:5002/x@" + digest, "localhost@" + digest, "localhost:5001@" + digest,
		"postgres@" + digest, "postgres:16@" + digest, "library/postgres@" + digest, "docker.io/postgres@" + digest,
		"docker.io/library/postgres@" + digest, "registry.example.com:5000/team/x@" + digest, "registry.example.com:5000/teams/x@" + digest,
		"a:1/acme/x@" + digest, "acme/sales", "acme/sales:1.0", "acme/sales@sha256:" + strings.ToUpper(digest[7:]),
		"acme/sales:@" + digest, "acme/sales@" + digest + "@" + digest, "acme//sales@" + digest, "acme/sales-.x@" + digest,
		"acme/sa__les@" + digest, "acme/sa___les@" + digest, "acme/sa---les@" + digest, "acme/sales:" + strings.Repeat("t", 128) + "@" + digest,
		"acme/sales:" + strings.Repeat("t", 129) + "@" + digest, "acme/sales:.v1@" + digest, "acme/sales:v1.0-rc_1@" + digest,
	}
	for set, args := range sets {
		t.Run(set, func(t *testing.T) {
			ns := apiservertest.Namespace("images")
			_, err := admin.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
			require.NoError(t, err)
			installPolicy(t, ns, args...)
			worker := rules.Rules{AllowedImages: workerAllowedImages(t, ns, args...), MaxDeadlineSeconds: longestDeadline}
			for _, image := range images {
				r := recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: "image", Kind: recipe.KindTask, StartTimeoutSeconds: 60, DeadlineSeconds: 60},
					Containers: []recipe.Container{{Name: "c", Image: image, Profile: recipe.ProfileBase}}}
				refusal, refused := worker.Check(r, pkgmodel.MaxJobSizes{})
				err := dryRun(admin, dbtRunJob(t, ns, func(j *batchv1.Job) { mainContainer(j).Image = image }))
				assert.Equal(t, !refused, err == nil, "%s: the worker says %q, the policy says %v", image, refusal.Text, err)
			}
		})
	}
}

// restrictedAt returns whether Kubernetes' own Pod Security admission allows
// pod at the Restricted level of Kubernetes version, and why not.
func restrictedAt(t testing.TB, version string, pod *corev1.PodTemplateSpec) (bool, string) {
	t.Helper()
	parts := strings.SplitN(strings.TrimPrefix(version, "v"), ".", 3)
	require.Len(t, parts, 3, "the Kubernetes version %s", version)
	v, err := psaapi.ParseVersion("v" + parts[0] + "." + parts[1])
	require.NoError(t, err)
	evaluator, err := psapolicy.NewEvaluator(psapolicy.DefaultChecks(), nil)
	require.NoError(t, err)
	result := psapolicy.AggregateCheckResults(evaluator.EvaluatePod(psaapi.LevelVersion{Level: psaapi.LevelRestricted, Version: v},
		&pod.ObjectMeta, &pod.Spec))
	return result.Allowed, result.ForbiddenReason() + ": " + result.ForbiddenDetail()
}

// The chart's admission policy holds a Job to Kubernetes' Restricted Pod
// Security Standard at the version of the cluster: for each setting the
// standard controls, its Restricted level and the Baseline one under it, set
// on a Job the worker builds to a value the standard allows and to one it
// forbids, the policy admits the Job exactly when Kubernetes' own Pod Security
// evaluator allows its pod. Each Job is first created in a namespace no policy
// binds, so the API server's own validation accepts every one of them.
func TestTheAdmissionPolicyHoldsAJobToKubernetesRestrictedStandard(t *testing.T) {
	f := newPolicyFixture(t)
	free := apiservertest.Namespace("free")
	_, err := f.admin.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: free}}, metav1.CreateOptions{})
	require.NoError(t, err)
	version := apiservertest.KubernetesVersion(t)
	yes, no := true, false
	podSC := func(j *batchv1.Job) *corev1.PodSecurityContext { return j.Spec.Template.Spec.SecurityContext }
	sc := func(j *batchv1.Job) *corev1.SecurityContext { return mainContainer(j).SecurityContext }
	initSC := func(j *batchv1.Job) *corev1.SecurityContext {
		return j.Spec.Template.Spec.InitContainers[0].SecurityContext
	}
	user := func(n int64) *int64 { return &n }
	seccomp := func(kind corev1.SeccompProfileType) *corev1.SeccompProfile {
		p := &corev1.SeccompProfile{Type: kind}
		if kind == corev1.SeccompProfileTypeLocalhost {
			profile := "profiles/job.json"
			p.LocalhostProfile = &profile
		}
		return p
	}
	apparmor := func(kind corev1.AppArmorProfileType) *corev1.AppArmorProfile {
		p := &corev1.AppArmorProfile{Type: kind}
		if kind == corev1.AppArmorProfileTypeLocalhost {
			profile := "job-profile"
			p.LocalhostProfile = &profile
		}
		return p
	}
	procMount := func(kind corev1.ProcMountType) *corev1.ProcMountType { return &kind }
	annotate := func(value string) func(*batchv1.Job) {
		return func(j *batchv1.Job) {
			j.Spec.Template.Annotations = map[string]string{"container.apparmor.security.beta.kubernetes.io/dbt-job": value}
		}
	}
	probe := func(host string, tcp bool) *corev1.Probe {
		p := &corev1.Probe{}
		if tcp {
			p.TCPSocket = &corev1.TCPSocketAction{Host: host, Port: intstr.FromInt32(8080)}
		} else {
			p.HTTPGet = &corev1.HTTPGetAction{Host: host, Path: "/", Port: intstr.FromInt32(8080)}
		}
		return p
	}
	variants := map[string]func(*batchv1.Job){
		"the Job as the worker builds it": func(*batchv1.Job) {},
		"hostNetwork":                     func(j *batchv1.Job) { j.Spec.Template.Spec.HostNetwork = true },
		"hostPID":                         func(j *batchv1.Job) { j.Spec.Template.Spec.HostPID = true },
		"hostIPC":                         func(j *batchv1.Job) { j.Spec.Template.Spec.HostIPC = true },
		"the pod's hostProcess": func(j *batchv1.Job) {
			j.Spec.Template.Spec.HostNetwork = true
			podSC(j).WindowsOptions = &corev1.WindowsSecurityContextOptions{HostProcess: &yes}
		},
		"privileged": func(j *batchv1.Job) { sc(j).Privileged, sc(j).AllowPrivilegeEscalation = &yes, nil },
		"an init container privileged": func(j *batchv1.Job) {
			initSC(j).Privileged, initSC(j).AllowPrivilegeEscalation = &yes, nil
		},
		"allowPrivilegeEscalation unset":           func(j *batchv1.Job) { sc(j).AllowPrivilegeEscalation = nil },
		"allowPrivilegeEscalation true":            func(j *batchv1.Job) { sc(j).AllowPrivilegeEscalation = &yes },
		"no capability dropped":                    func(j *batchv1.Job) { sc(j).Capabilities = nil },
		"capabilities dropped but not ALL":         func(j *batchv1.Job) { sc(j).Capabilities.Drop = []corev1.Capability{"NET_RAW"} },
		"capabilities all dropped in lower case":   func(j *batchv1.Job) { sc(j).Capabilities.Drop = []corev1.Capability{"all"} },
		"NET_BIND_SERVICE added":                   func(j *batchv1.Job) { sc(j).Capabilities.Add = []corev1.Capability{"NET_BIND_SERVICE"} },
		"NET_RAW added":                            func(j *batchv1.Job) { sc(j).Capabilities.Add = []corev1.Capability{"NET_RAW"} },
		"the pod's runAsNonRoot false":             func(j *batchv1.Job) { podSC(j).RunAsNonRoot = &no },
		"the pod's runAsNonRoot unset":             func(j *batchv1.Job) { podSC(j).RunAsNonRoot = nil },
		"a container's runAsNonRoot false":         func(j *batchv1.Job) { sc(j).RunAsNonRoot = &no },
		"a container's runAsNonRoot left to a pod": func(j *batchv1.Job) { sc(j).RunAsNonRoot = nil },
		"runAsNonRoot set nowhere": func(j *batchv1.Job) {
			podSC(j).RunAsNonRoot = nil
			for i := range j.Spec.Template.Spec.InitContainers {
				j.Spec.Template.Spec.InitContainers[i].SecurityContext.RunAsNonRoot = nil
			}
			sc(j).RunAsNonRoot = nil
		},
		"the pod's runAsUser 0":                         func(j *batchv1.Job) { podSC(j).RunAsUser = user(0) },
		"the pod's runAsUser 1000":                      func(j *batchv1.Job) { podSC(j).RunAsUser = user(1000) },
		"a container's runAsUser 0":                     func(j *batchv1.Job) { sc(j).RunAsUser = user(0) },
		"a container's runAsUser 1000":                  func(j *batchv1.Job) { sc(j).RunAsUser = user(1000) },
		"the pod's seccomp profile Unconfined":          func(j *batchv1.Job) { podSC(j).SeccompProfile = seccomp(corev1.SeccompProfileTypeUnconfined) },
		"the pod's seccomp profile Localhost":           func(j *batchv1.Job) { podSC(j).SeccompProfile = seccomp(corev1.SeccompProfileTypeLocalhost) },
		"the pod's seccomp profile unset":               func(j *batchv1.Job) { podSC(j).SeccompProfile = nil },
		"a container's seccomp profile left to the pod": func(j *batchv1.Job) { sc(j).SeccompProfile = nil },
		"seccomp profile set nowhere for a container": func(j *batchv1.Job) {
			podSC(j).SeccompProfile = nil
			sc(j).SeccompProfile = nil
		},
		"a container's seccomp profile Unconfined": func(j *batchv1.Job) { sc(j).SeccompProfile = seccomp(corev1.SeccompProfileTypeUnconfined) },
		"a container's seccomp profile Localhost":  func(j *batchv1.Job) { sc(j).SeccompProfile = seccomp(corev1.SeccompProfileTypeLocalhost) },
		"the pod's AppArmor profile Unconfined":    func(j *batchv1.Job) { podSC(j).AppArmorProfile = apparmor(corev1.AppArmorProfileTypeUnconfined) },
		"the pod's AppArmor profile RuntimeDefault": func(j *batchv1.Job) {
			podSC(j).AppArmorProfile = apparmor(corev1.AppArmorProfileTypeRuntimeDefault)
		},
		"a container's AppArmor profile Localhost": func(j *batchv1.Job) { sc(j).AppArmorProfile = apparmor(corev1.AppArmorProfileTypeLocalhost) },
		"a container's AppArmor profile Unconfined": func(j *batchv1.Job) {
			sc(j).AppArmorProfile = apparmor(corev1.AppArmorProfileTypeUnconfined)
		},
		"an AppArmor annotation unconfined":        annotate("unconfined"),
		"an AppArmor annotation runtime/default":   annotate("runtime/default"),
		"an AppArmor annotation localhost/profile": annotate("localhost/job-profile"),
		"the pod's SELinux type spc_t":             func(j *batchv1.Job) { podSC(j).SELinuxOptions = &corev1.SELinuxOptions{Type: "spc_t"} },
		"the pod's SELinux type container_t":       func(j *batchv1.Job) { podSC(j).SELinuxOptions = &corev1.SELinuxOptions{Type: "container_t"} },
		"the pod's SELinux level":                  func(j *batchv1.Job) { podSC(j).SELinuxOptions = &corev1.SELinuxOptions{Level: "s0:c123,c456"} },
		"a container's SELinux user":               func(j *batchv1.Job) { sc(j).SELinuxOptions = &corev1.SELinuxOptions{User: "system_u"} },
		"a container's SELinux role":               func(j *batchv1.Job) { sc(j).SELinuxOptions = &corev1.SELinuxOptions{Role: "system_r"} },
		"a container's SELinux type container_engine_t": func(j *batchv1.Job) {
			sc(j).SELinuxOptions = &corev1.SELinuxOptions{Type: "container_engine_t"}
		},
		"procMount Default": func(j *batchv1.Job) { sc(j).ProcMount = procMount(corev1.DefaultProcMount) },
		"procMount Unmasked": func(j *batchv1.Job) {
			j.Spec.Template.Spec.HostUsers = &no
			sc(j).ProcMount = procMount(corev1.UnmaskedProcMount)
		},
		"a safe sysctl": func(j *batchv1.Job) {
			podSC(j).Sysctls = []corev1.Sysctl{{Name: "net.ipv4.tcp_rmem", Value: "4096 87380 6291456"}}
		},
		"an unsafe sysctl": func(j *batchv1.Job) {
			podSC(j).Sysctls = []corev1.Sysctl{{Name: "kernel.msgmax", Value: "65536"}}
		},
		"a container port": func(j *batchv1.Job) {
			mainContainer(j).Ports = []corev1.ContainerPort{{ContainerPort: 8080}}
		},
		"a host port": func(j *batchv1.Job) {
			mainContainer(j).Ports = []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 8080}}
		},
		"a probe of the container's own address": func(j *batchv1.Job) { mainContainer(j).LivenessProbe = probe("", false) },
		"a liveness probe of a host":             func(j *batchv1.Job) { mainContainer(j).LivenessProbe = probe("10.0.0.1", false) },
		"a readiness probe of a host":            func(j *batchv1.Job) { mainContainer(j).ReadinessProbe = probe("10.0.0.1", true) },
		"a startup probe of a host":              func(j *batchv1.Job) { mainContainer(j).StartupProbe = probe("10.0.0.1", false) },
		"a preStop handler of a host": func(j *batchv1.Job) {
			mainContainer(j).Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{HTTPGet: probe("10.0.0.1", false).HTTPGet}}
		},
		"a postStart handler of a host": func(j *batchv1.Job) {
			mainContainer(j).Lifecycle = &corev1.Lifecycle{PostStart: &corev1.LifecycleHandler{TCPSocket: probe("10.0.0.1", true).TCPSocket}}
		},
	}
	// The rule the policy names when it refuses each variant the standard
	// forbids: the first of its validations the variant breaks, so each
	// validation is shown to refuse on its own.
	says := map[string]string{
		"hostNetwork": "network, process or IPC namespace", "hostPID": "network, process or IPC namespace",
		"hostIPC": "network, process or IPC namespace", "the pod's hostProcess": "Windows HostProcess",
		"privileged": "privileged containers: dbt-job", "an init container privileged": "privileged containers: mask-setup",
		"allowPrivilegeEscalation unset": "allowPrivilegeEscalation", "allowPrivilegeEscalation true": "allowPrivilegeEscalation",
		"no capability dropped": "drop ALL capabilities", "capabilities dropped but not ALL": "drop ALL capabilities",
		"capabilities all dropped in lower case": "drop ALL capabilities", "NET_RAW added": "drop ALL capabilities",
		"the pod's runAsNonRoot false": "runAsNonRoot", "a container's runAsNonRoot false": "runAsNonRoot",
		"runAsNonRoot set nowhere": "runAsNonRoot", "the pod's runAsUser 0": "runAsUser to 0", "a container's runAsUser 0": "runAsUser to 0",
		"the pod's seccomp profile Unconfined": "seccomp profile", "seccomp profile set nowhere for a container": "seccomp profile",
		"a container's seccomp profile Unconfined": "seccomp profile", "the pod's AppArmor profile Unconfined": "AppArmor profile",
		"a container's AppArmor profile Unconfined": "AppArmor profile", "an AppArmor annotation unconfined": "AppArmor profile",
		"the pod's SELinux type spc_t": "SELinux", "a container's SELinux user": "SELinux", "a container's SELinux role": "SELinux",
		"procMount Unmasked": "procMount", "an unsafe sysctl": "sysctl outside the safe set", "a host port": "host port",
		"a liveness probe of a host": "probe or lifecycle handler names a host", "a readiness probe of a host": "probe or lifecycle handler names a host",
		"a startup probe of a host": "probe or lifecycle handler names a host", "a preStop handler of a host": "probe or lifecycle handler names a host",
		"a postStart handler of a host": "probe or lifecycle handler names a host",
	}
	for name := range says {
		require.Contains(t, variants, name, "the test names a rule for a variant it does not have")
	}
	for name, change := range variants {
		t.Run(name, func(t *testing.T) {
			job := dbtRunJob(t, f.ns, change)
			allowed, why := restrictedAt(t, version, &job.Spec.Template)
			valid := job.DeepCopy()
			valid.Namespace = free
			require.NoError(t, dryRun(f.admin, valid), "the API server's own validation refuses the variant")
			err := dryRun(f.admin, job)
			if allowed {
				assert.NoError(t, err, "Kubernetes' Restricted standard allows the pod, and the policy refuses it")
				return
			}
			require.Error(t, err, "Kubernetes' Restricted standard forbids the pod (%s), and the policy admits it", why)
			require.Contains(t, says, name, "the test names no rule for a variant the standard forbids")
			assert.Contains(t, err.Error(), f.policy)
			assert.Contains(t, err.Error(), "Restricted settings: ")
			assert.Contains(t, err.Error(), says[name])
		})
	}
}

// chartJobs are the Jobs the chart renders for namespace ns with the golden
// values and args: its own setup Jobs.
func chartJobs(t testing.TB, ns string, args ...string) []*batchv1.Job {
	t.Helper()
	var jobs []*batchv1.Job
	for _, doc := range documents(t, renderChart(t, ns, append(policyValues(t), args...)...)) {
		var head metav1.TypeMeta
		require.NoError(t, json.Unmarshal(doc, &head))
		if head.Kind != "Job" {
			continue
		}
		job := &batchv1.Job{}
		require.NoError(t, json.Unmarshal(doc, job))
		jobs = append(jobs, job)
	}
	return jobs
}

// The chart's own setup Jobs (db-init-migrate, streams-init and
// minio-bucket-init), which mount the install's own Secrets, are left out of
// the admission policy when Helm creates them with an admin's rights, which
// include deleting the policy's binding, in both the bundled and the BYO
// topology, where they are hooks; the worker's ServiceAccount creating one of
// them is refused all the same.
func TestTheAdmissionPolicyLeavesOutTheChartsSetupJobsUnlessTheWorkerCreatesOne(t *testing.T) {
	f := newPolicyFixture(t)
	topologies := map[string][]string{
		"bundled": nil,
		"byo":     {"-f", "../../../scripts/install-test/values-byo-inline.yaml"},
	}
	for topology, args := range topologies {
		t.Run(topology, func(t *testing.T) {
			jobs := chartJobs(t, f.ns, args...)
			require.NotEmpty(t, jobs, "the chart renders no Job")
			for _, job := range jobs {
				assert.NoError(t, dryRun(f.admin, job), "Helm creates the chart's Job %s", job.Name)
				err := dryRun(f.worker, job)
				require.Error(t, err, "the worker creates the chart's Job %s", job.Name)
				assert.Contains(t, err.Error(), f.policy)
			}
		})
	}
}

// The labels of the chart's setup Jobs leave a Job out of the admission
// policy only for a requester who may delete the policy's binding, as
// whoever installs the chart may, and who could therefore switch the policy
// off anyway: a requester who may create Jobs in the namespace and nothing
// more is refused a Job with those labels all the same, and so is the
// worker's ServiceAccount, even once it may delete the binding.
func TestTheAdmissionPolicyLeavesOutASetupJobOnlyForWhoeverMayDeleteItsBinding(t *testing.T) {
	f := newPolicyFixture(t)
	jobs := chartJobs(t, f.ns)
	require.NotEmpty(t, jobs, "the chart renders no Job")
	creator := jobCreator(t, f, "creator")
	installer := jobCreator(t, f, "installer")
	mayDeleteTheBinding(t, f, "installer", installer)
	mayDeleteTheBinding(t, f, "worker", f.worker)
	refused := map[string]kubernetes.Interface{
		"a requester who may only create Jobs":     creator,
		"the worker, which may delete the binding": f.worker,
	}
	for _, job := range jobs {
		for who, cs := range refused {
			err := dryRun(cs, job)
			require.Error(t, err, "%s creates the chart's Job %s", who, job.Name)
			assert.Contains(t, err.Error(), f.policy)
		}
		assert.NoError(t, dryRun(installer, job), "a requester who may delete the policy's binding creates the chart's Job %s", job.Name)
	}
}

// jobCreator is a client of a new ServiceAccount name of namespace f.ns,
// which may create Jobs there and nothing more, returned once the API
// server's authorizer lets it.
func jobCreator(t testing.TB, f policyFixture, name string) kubernetes.Interface {
	t.Helper()
	_, err := f.admin.CoreV1().ServiceAccounts(f.ns).Create(context.Background(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name}},
		metav1.CreateOptions{})
	require.NoError(t, err)
	apiservertest.BindRole(t, f.ns, name, []rbacv1.PolicyRule{{APIGroups: []string{batchv1.GroupName}, Resources: []string{"jobs"}, Verbs: []string{"create"}}})
	cs, err := kubernetes.NewForConfig(apiservertest.Config(apiservertest.Token(t, f.ns, name)))
	require.NoError(t, err)
	waitAllowed(t, cs, authorizationv1.ResourceAttributes{Namespace: f.ns, Group: batchv1.GroupName, Resource: "jobs", Verb: "create"})
	return cs
}

// mayDeleteTheBinding lets the ServiceAccount sa of namespace f.ns delete the
// admission policy's binding, through a ClusterRole and its binding that the
// test removes when it ends, and returns once the API server's authorizer
// lets cs, that ServiceAccount's client, do so.
func mayDeleteTheBinding(t testing.TB, f policyFixture, sa string, cs kubernetes.Interface) {
	t.Helper()
	ctx := context.Background()
	// Cluster-wide objects outlive the test's namespace, so each is named
	// after it.
	name := f.ns + "-" + sa + "-deletes-the-binding"
	_, err := f.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{admissionv1.GroupName}, Resources: []string{"validatingadmissionpolicybindings"},
			ResourceNames: []string{f.policy}, Verbs: []string{"delete"}}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.admin.RbacV1().ClusterRoles().Delete(context.Background(), name, metav1.DeleteOptions{}) })
	_, err = f.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: sa, Namespace: f.ns}},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name}}, metav1.CreateOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = f.admin.RbacV1().ClusterRoleBindings().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	waitAllowed(t, cs, authorizationv1.ResourceAttributes{Group: admissionv1.GroupName, Resource: "validatingadmissionpolicybindings",
		Name: f.policy, Verb: "delete"})
}

// waitAllowed returns once the API server's authorizer lets cs do what
// attributes name: a new binding reaches the authorizer a moment after it is
// created.
func waitAllowed(t testing.TB, cs kubernetes.Interface, attributes authorizationv1.ResourceAttributes) {
	t.Helper()
	require.Eventually(t, func() bool {
		review, err := cs.AuthorizationV1().SelfSubjectAccessReviews().Create(context.Background(), &authorizationv1.SelfSubjectAccessReview{
			Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &attributes}}, metav1.CreateOptions{})
		return err == nil && review.Status.Allowed
	}, 30*time.Second, 100*time.Millisecond, "never allowed to %s %s %s", attributes.Verb, attributes.Resource, attributes.Name)
}

// The admission policy binds the release's namespace only: a Job that mounts
// a Kubernetes token in another namespace is the policy's business no more.
func TestTheAdmissionPolicyChecksOnlyTheReleasesNamespace(t *testing.T) {
	f := newPolicyFixture(t)
	other := apiservertest.Namespace("other")
	_, err := f.admin.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}}, metav1.CreateOptions{})
	require.NoError(t, err)
	job := dbtRunJob(t, other, func(j *batchv1.Job) { j.Spec.Template.Spec.AutomountServiceAccountToken = nil })
	assert.NoError(t, dryRun(f.admin, job))
	job.Namespace = f.ns
	assert.Error(t, dryRun(f.admin, job), "the same Job in the release's namespace")
}

// A Job keeps the pod template and the deadline it was created with: once a
// Job the admission policy admitted exists, a change to its deadline, or to
// its pod template while it is suspended (when Kubernetes lets the scheduling
// settings, labels and annotations of the template change, an AppArmor
// annotation among them), is refused whoever makes it, so a worker that is
// broken cannot take a Job outside the rules after its creation. The worker's
// own changes, its notes and labels on the Job and its time-to-live, are
// admitted.
func TestTheAdmissionPolicyKeepsAJobsPodTemplateAndDeadline(t *testing.T) {
	f := newPolicyFixture(t)
	ctx := context.Background()
	job := dbtRunJob(t, f.ns, func(j *batchv1.Job) {
		suspended := true
		j.Spec.Suspend = &suspended
	})
	_, err := f.worker.BatchV1().Jobs(f.ns).Create(ctx, job, metav1.CreateOptions{})
	require.NoError(t, err, "the worker creates a suspended Job that keeps the rules")
	refused := map[string]string{
		"a deadline over the longest": fmt.Sprintf(`{"spec":{"activeDeadlineSeconds":%d}}`, longestDeadline+1),
		"a shorter deadline":          `{"spec":{"activeDeadlineSeconds":60}}`,
		"no deadline":                 `{"spec":{"activeDeadlineSeconds":null}}`,
		"an AppArmor annotation unconfined on the pod template": `{"spec":{"template":{"metadata":{"annotations":` +
			`{"container.apparmor.security.beta.kubernetes.io/dbt-job":"unconfined"}}}}}`,
		"a label on the pod template": `{"spec":{"template":{"metadata":{"labels":{"extra":"yes"}}}}}`,
	}
	for name, patch := range refused {
		for who, cs := range map[string]kubernetes.Interface{"the worker": f.worker, "an admin": f.admin} {
			_, err := cs.BatchV1().Jobs(f.ns).Patch(ctx, job.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
			require.Error(t, err, "%s: %s changes the Job", name, who)
			assert.Contains(t, err.Error(), f.policy, "%s, by %s: the refusal is the policy's", name, who)
			assert.Contains(t, err.Error(), "pod template and deadline", "%s, by %s", name, who)
		}
	}
	admitted := map[string]string{
		"a note of the worker":   `{"metadata":{"annotations":{"continuo-worker/exit-stored-at":"2026-12-09T10:00:00Z"}}}`,
		"the worker's label":     `{"metadata":{"labels":{"continuo.dev/worker":"worker"}}}`,
		"the Job's time-to-live": `{"spec":{"ttlSecondsAfterFinished":3600}}`,
	}
	for name, patch := range admitted {
		_, err := f.worker.BatchV1().Jobs(f.ns).Patch(ctx, job.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
		assert.NoError(t, err, "the worker changes %s", name)
	}
}

// A Job an execution-controller of an earlier version created before the
// admission policy existed, which breaks the rules of a creation (no worker
// label, no project note, its token left to the ServiceAccount), takes every
// change the worker makes to a Job once the policy is in place: the worker
// adopts it (k8sjobs.Jobs.Adopt: its label, notes and time-to-live) and notes
// on it when its record was stored (MarkStored), and the garbage collector
// takes the finalizer of a foreground deletion off it, since the rules of a
// creation are not checked again on an update. Its deadline still cannot
// change, and a deadline of 0 and no deadline, which only a Job created before
// the policy can have, never become one another.
func TestTheAdmissionPolicyLetsTheWorkerChangeAJobCreatedBeforeIt(t *testing.T) {
	ns := apiservertest.Namespace("policy")
	cfg := apiservertest.WorkerConfig(t, ns, nil, []string{"continuo-job"}, nil)
	worker, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	admin := apiservertest.Admin(t)
	ctx := context.Background()
	labels := map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "1"}
	earlier := func(name string, deadline *int64) *batchv1.Job {
		return dbtRunJob(t, ns, func(j *batchv1.Job) {
			j.Name = name
			j.Labels, j.Annotations = labels, nil
			j.Spec.Template.Labels = labels
			j.Spec.Template.Spec.AutomountServiceAccountToken = nil
			j.Spec.ActiveDeadlineSeconds = deadline
			suspended := true
			j.Spec.Suspend = &suspended
		})
	}
	zero, hour := int64(0), int64(3600)
	for _, job := range []*batchv1.Job{earlier("job-e", &hour), earlier("job-zero", &zero), earlier("job-none", nil)} {
		_, err := admin.BatchV1().Jobs(ns).Create(ctx, job, metav1.CreateOptions{})
		require.NoError(t, err, "with no policy yet, an earlier execution-controller creates %s, which breaks the worker's rules", job.Name)
	}
	policy := installPolicy(t, ns)

	jobs := k8sjobs.New(worker, goldenSettingsIn(t, ns))
	_, adopted, err := jobs.Adopt(ctx, "a-1", 7, protocol.AdoptableJob{Name: "job-e", Labels: labels})
	require.NoError(t, err, "the worker adopts the Job")
	require.True(t, adopted)
	require.NoError(t, jobs.MarkStored(ctx, "job-e", goldenNow), "the worker notes when the Job's record was stored")
	for _, patch := range []string{`{"metadata":{"finalizers":["foregroundDeletion"]}}`, `{"metadata":{"finalizers":null}}`} {
		_, err := admin.BatchV1().Jobs(ns).Patch(ctx, "job-e", types.MergePatchType, []byte(patch), metav1.PatchOptions{})
		require.NoError(t, err, "the finalizer of a foreground deletion comes and goes")
	}
	for name, patch := range map[string]string{
		"job-e":    `{"spec":{"activeDeadlineSeconds":60}}`,
		"job-zero": `{"spec":{"activeDeadlineSeconds":null}}`,
		"job-none": `{"spec":{"activeDeadlineSeconds":0}}`,
	} {
		_, err := worker.BatchV1().Jobs(ns).Patch(ctx, name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
		require.Error(t, err, "the worker changes the deadline of %s: %s", name, patch)
		assert.Contains(t, err.Error(), policy)
	}
}

// Every rule of the admission policy but one is a rule of a creation, which
// an update leaves out (request.operation != 'CREATE'), and the one other is
// the rule of an update, which a creation leaves out: a rule added without
// its guard would refuse the worker's notes on a Job created before it.
func TestEveryRuleOfTheAdmissionPolicyNamesTheOperationItChecks(t *testing.T) {
	policy, _ := renderedPolicy(t, apiservertest.Namespace("policy"))
	updates := 0
	for i, v := range policy.Spec.Validations {
		switch {
		case guarded(v.Expression, "request.operation != 'UPDATE' || ("):
			updates++
		default:
			assert.True(t, guarded(v.Expression, "request.operation != 'CREATE' || ("),
				"validation %d is not wholly a rule of a creation: %s", i, v.Expression)
		}
	}
	assert.Equal(t, 1, updates, "one rule checks an update")
	assert.ElementsMatch(t, []admissionv1.OperationType{admissionv1.Create, admissionv1.Update},
		policy.Spec.MatchConstraints.ResourceRules[0].Operations)
}

// guarded reports whether the CEL expression is guard followed by the rest of
// the rule and the parenthesis that closes guard's, at its very end, so the
// guard covers the whole rule: `guard a)` is guarded, `guard a) || b` is not.
// Parentheses inside a quoted text do not count.
func guarded(expression, guard string) bool {
	rest, ok := strings.CutPrefix(expression, guard)
	if !ok {
		return false
	}
	depth := 1
	var quote rune
	escaped := false
	for i, r := range rest {
		switch {
		case escaped:
			escaped = false
		case quote != 0 && r == '\\':
			escaped = true
		case quote != 0:
			if r == quote {
				quote = 0
			}
		case r == '\'' || r == '"':
			quote = r
		case r == '(':
			depth++
		case r == ')':
			depth--
			if depth == 0 {
				return i == len(rest)-1
			}
		}
	}
	return false
}
