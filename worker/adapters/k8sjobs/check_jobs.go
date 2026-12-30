package k8sjobs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// checkJobLabel names the check Job on its pod, so the adapter lists the
// pod of one check Job by its own label, whether or not a Job controller
// added its own.
const checkJobLabel = "continuo.dev/check-job"

// checkJobTTL is Kubernetes' own time-to-live of a finished check Job: the
// worker deletes each one once read, and Kubernetes removes one it left.
const checkJobTTL = int32(10 * 60)

// defaultCheckPoll is how often RunCheckJob reads a check Job's pod when
// Settings.CheckPoll is unset: one request each time.
const defaultCheckPoll = 3 * time.Second

var _ ports.CheckJobs = (*Jobs)(nil)

// CheckJobOf returns the check Job r describes, named name: the worker's
// check label, the Job network label (recipe.JobNetworkLabel), which puts its
// pod under the Job network policy every Job of the worker runs under, and the
// Job's name on the Job and its pod, beside app=dbt-job, the label of a
// task's Job; the note of the project r names, when it names one; no retry
// inside Kubernetes; r's deadline, which names no machine timeout and so counts
// from the Job's creation, as the Job's active deadline; a time-to-live
// of 10 minutes once finished; and the pod every Job of the worker runs
// (podSpec), without the pod token, which only a task's Job has, each container
// leaving the end of its log as its termination message when it fails, which
// mask masked in the pod. Its containers request no CPU and no memory: the
// worker takes no work until its checks passed, and on a full cluster a check
// Job that waited for room would fail at its start timeout.
func CheckJobOf(s Settings, r recipe.Recipe, name string, now time.Time) *batchv1.Job {
	labels := map[string]string{checks.JobLabel: s.WorkerID, recipe.JobNetworkLabel: s.WorkerID, checkJobLabel: name,
		"app": "dbt-job", "continuo.dev/check": r.Job.Kind}
	backoffLimit, ttl, deadline := int32(0), checkJobTTL, int64(r.Job.DeadlineSeconds)
	s.Sizes = s.Sizes.Unreserved()
	spec := podSpec(s, r, "", now.Add(time.Duration(r.Job.DeadlineSeconds)*time.Second))
	for i := range spec.InitContainers {
		spec.InitContainers[i].TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	}
	for i := range spec.Containers {
		spec.Containers[i].TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.Namespace, Labels: labels, Annotations: withProject(map[string]string{}, r)},
		Spec: batchv1.JobSpec{BackoffLimit: &backoffLimit, TTLSecondsAfterFinished: &ttl, ActiveDeadlineSeconds: &deadline,
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: spec}},
	}
}

// RunCheckJob implements ports.CheckJobs. It reads the Job's pod every
// Settings.CheckPoll, live, and ends the wait once the pod finished, or a
// container cannot start and every other one that can run ended, or the
// recipe's start timeout passed with no container started, or its deadline
// passed. The Job is deleted in the foreground before it returns.
func (j *Jobs) RunCheckJob(ctx context.Context, r recipe.Recipe) (checks.JobOutcome, error) {
	name, err := checkJobName()
	if err != nil {
		return checks.JobOutcome{}, err
	}
	created := time.Now()
	job := CheckJobOf(j.settings, r, name, created)
	if _, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
		if ctx.Err() != nil {
			return checks.JobOutcome{}, ctx.Err()
		}
		return notRun(r, "could not be created: "+err.Error()), nil
	}
	defer func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_ = j.Delete(dctx, name)
	}()
	poll := j.settings.CheckPoll
	if poll <= 0 {
		poll = defaultCheckPoll
	}
	startTimeout := time.Duration(r.Job.StartTimeoutSeconds) * time.Second
	deadline := time.Duration(r.Job.DeadlineSeconds) * time.Second
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		pods, err := j.clientset.CoreV1().Pods(j.settings.Namespace).List(ctx, metav1.ListOptions{LabelSelector: checkJobLabel + "=" + name})
		if ctx.Err() != nil {
			return checks.JobOutcome{}, ctx.Err()
		}
		var pod *corev1.Pod
		if err == nil && len(pods.Items) > 0 {
			pod = &pods.Items[0]
		}
		o := outcomeOf(r, pod)
		elapsed := time.Since(created)
		switch {
		case pod != nil && ended(pod):
			return o, nil
		case !anyStarted(pod) && elapsed >= startTimeout:
			o.Problem = "did not start a container within " + startTimeout.String() + podReason(pod)
			return o, nil
		case elapsed >= deadline:
			o.Problem = "did not end within " + deadline.String()
			return o, nil
		}
		select {
		case <-ctx.Done():
			return checks.JobOutcome{}, ctx.Err()
		case <-tick.C:
		}
	}
}

// DeleteCheckJobs implements ports.CheckJobs: it lists the check Jobs of the
// worker by its check label and deletes each, in the foreground.
func (j *Jobs) DeleteCheckJobs(ctx context.Context) error {
	jobs, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).List(ctx, metav1.ListOptions{LabelSelector: checks.JobLabel + "=" + j.settings.WorkerID})
	if err != nil {
		return fmt.Errorf("list the worker's check Jobs: %w", err)
	}
	for _, job := range jobs.Items {
		if err := j.Delete(ctx, job.Name); err != nil && !k8serrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// checkJobName is a name of its own for a check Job: worker-check- and 10
// random hex digits.
func checkJobName() (string, error) {
	b := make([]byte, 5)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("name a check Job: %w", err)
	}
	return "worker-check-" + hex.EncodeToString(b), nil
}

// notRun is the outcome of r's Job that never ran, for problem.
func notRun(r recipe.Recipe, problem string) checks.JobOutcome {
	o := outcomeOf(r, nil)
	o.Problem = problem
	return o
}

// outcomeOf is what pod shows of each container of r, in r's order; with no
// pod, every container is named and none ended.
func outcomeOf(r recipe.Recipe, pod *corev1.Pod) checks.JobOutcome {
	statuses := map[string]corev1.ContainerStatus{}
	if pod != nil {
		for _, s := range append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
			statuses[s.Name] = s
		}
	}
	var o checks.JobOutcome
	for _, c := range r.Containers {
		out := checks.ContainerOutcome{Name: c.Name, Image: c.Image}
		s := statuses[c.Name]
		switch {
		case s.State.Terminated != nil:
			out.Ended, out.ExitCode, out.Message = true, s.State.Terminated.ExitCode, s.State.Terminated.Message
		case s.State.Waiting != nil && attempt.IsStartError(s.State.Waiting.Reason):
			out.Waiting = s.State.Waiting.Reason
			if s.State.Waiting.Message != "" {
				out.Waiting += ": " + s.State.Waiting.Message
			}
		}
		o.Containers = append(o.Containers, out)
	}
	return o
}

// ended reports whether pod's wait is over: it finished, an init container
// cannot start (none after it ever runs), or a main container cannot start
// and every other main container ended or cannot start either.
func ended(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	for _, s := range pod.Status.InitContainerStatuses {
		if s.State.Waiting != nil && attempt.IsStartError(s.State.Waiting.Reason) {
			return true
		}
	}
	stuck, settled := false, true
	for _, s := range pod.Status.ContainerStatuses {
		switch {
		case s.State.Waiting != nil && attempt.IsStartError(s.State.Waiting.Reason):
			stuck = true
		case s.State.Terminated == nil:
			settled = false
		}
	}
	return stuck && settled && len(pod.Status.ContainerStatuses) == len(pod.Spec.Containers)
}

// anyStarted reports whether a container of pod started, or ended, or
// cannot start: its pod is no longer waiting to be scheduled or to pull.
func anyStarted(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, s := range append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
		if s.State.Running != nil || s.State.Terminated != nil || (s.State.Waiting != nil && attempt.IsStartError(s.State.Waiting.Reason)) {
			return true
		}
	}
	return false
}

// podReason is why pod has not started, as its condition PodScheduled says
// (": Unschedulable: 0/3 nodes are available ..."), or that Kubernetes
// created no pod: a ResourceQuota, a LimitRange or an admission policy may refuse it.
func podReason(pod *corev1.Pod) string {
	if pod == nil {
		return ": Kubernetes created no pod for it (a ResourceQuota, a LimitRange or an admission policy may refuse it)"
	}
	if c, scheduled := podScheduled(pod); !scheduled && c.Reason != "" {
		return ": " + c.Reason + ": " + c.Message
	}
	return ""
}
