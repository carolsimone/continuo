// Package k8sjobs is the worker's Kubernetes adapter: it builds the Job a
// recipe describes, creates or adopts it, reads it and its pods live, reads
// the main container's log, notes the worker's facts and the sealed exit
// record on the Job, deletes it, and watches the worker's Jobs and pods for
// changes. Kubernetes' words stay here: an Observation carries them to the
// worker's domain, which turns them into plain words.
package k8sjobs

import (
	"maps"
	"strconv"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Settings are the install's settings every Job the worker creates follows.
type Settings struct {
	// Namespace is the worker's own namespace, where its Jobs run.
	Namespace string
	// WorkerID is the worker's id, which its label on every Job names.
	WorkerID string
	// JobServiceAccount is the ServiceAccount, with no permissions, every Job
	// pod runs under (JOB_SERVICE_ACCOUNT).
	JobServiceAccount string
	// JobTTL is how long the worker keeps a finished Job once its exit record
	// is stored (JOB_TTL_SECONDS).
	JobTTL time.Duration
}

// The worker's notes on a Job: the attempt it runs, the Run intent the
// worker created it for, the recipe's time limits, what the worker judged
// before it deleted the Job to end the attempt, the sealed exit record and
// when execution-controller stored it.
const (
	annotationAttempt          = "continuo-worker/attempt"
	annotationIntent           = "continuo-worker/intent"
	annotationStartTimeout     = "continuo-worker/start-timeout-seconds"
	annotationDeadline         = "continuo-worker/deadline-seconds"
	annotationStopOnStartError = "continuo-worker/stop-on-start-error"
	annotationJudged           = "continuo-worker/judged"
	annotationExit             = "continuo-worker/exit"
	annotationExitStoredAt     = "continuo-worker/exit-stored-at"
)

// lastResortMargin is how much longer than the worker's debugging window
// (Settings.JobTTL) Kubernetes' own time-to-live of a finished Job is: a
// week, so Kubernetes removes a Job only when the worker never deleted it.
const lastResortMargin = 7 * 24 * time.Hour

// nonrootUID is the user continuo's own images run as.
const nonrootUID = int64(65532)

// JobOf returns the Job r describes for attempt, created for Run intent
// intent: its labels and the worker's label on the Job and its pod, the
// worker's notes, no retry inside Kubernetes, the recipe's deadline as the
// Job's active deadline, Kubernetes' own time-to-live a week past the
// worker's debugging window, a pod that never restarts and runs under the Job
// ServiceAccount with no token mounted and Kubernetes' Restricted settings,
// an emptyDir for each scratch folder, and each container with the security
// context of its profile.
func JobOf(s Settings, r recipe.Recipe, attempt string, intent uint64) *batchv1.Job {
	labels := map[string]string{recipe.WorkerLabel: s.WorkerID}
	maps.Copy(labels, r.Job.Labels)
	podLabels := maps.Clone(labels)
	backoffLimit, ttl := int32(0), int32((s.JobTTL + lastResortMargin).Seconds())
	deadline := int64(r.Job.DeadlineSeconds)
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: r.Job.Name, Namespace: s.Namespace, Labels: labels,
			Annotations: map[string]string{
				annotationAttempt:          attempt,
				annotationIntent:           strconv.FormatUint(intent, 10),
				annotationStartTimeout:     strconv.FormatUint(uint64(r.Job.StartTimeoutSeconds), 10),
				annotationDeadline:         strconv.FormatUint(uint64(r.Job.DeadlineSeconds), 10),
				annotationStopOnStartError: strconv.FormatBool(r.Job.StopOnStartError),
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &deadline,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec:       podSpec(s, r),
			},
		},
	}
}

func podSpec(s Settings, r recipe.Recipe) corev1.PodSpec {
	noToken, nonRoot := false, true
	grace := int64(workerprotocol.PodStopGrace.Seconds())
	spec := corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: &grace,
		ServiceAccountName:            s.JobServiceAccount,
		AutomountServiceAccountToken:  &noToken,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:   &nonRoot,
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}
	for _, name := range r.Scratch {
		spec.Volumes = append(spec.Volumes, corev1.Volume{Name: name,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	}
	for _, c := range r.Containers {
		if c.Init {
			spec.InitContainers = append(spec.InitContainers, container(c))
		} else {
			spec.Containers = append(spec.Containers, container(c))
		}
	}
	return spec
}

// container is the container c of a recipe: its plain environment values,
// then each secret key as a value Kubernetes reads from that key of that
// Secret, which must exist, so the worker writes only the names and never
// reads a value.
func container(c recipe.Container) corev1.Container {
	out := corev1.Container{Name: c.Name, Image: c.Image, ImagePullPolicy: corev1.PullIfNotPresent,
		Command: c.Command, SecurityContext: securityContext(c.Profile)}
	for _, e := range c.Env {
		out.Env = append(out.Env, corev1.EnvVar{Name: e.Name, Value: e.Value})
	}
	for _, k := range c.SecretKeys {
		out.Env = append(out.Env, corev1.EnvVar{Name: k.Env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: k.Secret}, Key: k.Key}}})
	}
	for _, secret := range c.Secrets {
		out.EnvFrom = append(out.EnvFrom, corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: secret}}})
	}
	for _, m := range c.Mounts {
		out.VolumeMounts = append(out.VolumeMounts, corev1.VolumeMount{Name: m.Scratch, MountPath: m.Path, ReadOnly: m.ReadOnly})
	}
	return out
}

// securityContext is a container's security context for profile: Kubernetes'
// Restricted settings (every capability dropped, no privilege escalation, the
// RuntimeDefault seccomp profile, a user that is not root), with user 65532
// and a read-only root filesystem for continuo's own images (nonroot), the
// image's own user and a read-only root filesystem for a team's image (base),
// and the same with a writable root filesystem (base_writable_root).
func securityContext(p recipe.Profile) *corev1.SecurityContext {
	no, yes := false, true
	sc := &corev1.SecurityContext{
		AllowPrivilegeEscalation: &no,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		RunAsNonRoot:             &yes,
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	switch p {
	case recipe.ProfileNonroot:
		uid := nonrootUID
		sc.RunAsUser, sc.ReadOnlyRootFilesystem = &uid, &yes
	case recipe.ProfileBase:
		sc.ReadOnlyRootFilesystem = &yes
	}
	return sc
}
