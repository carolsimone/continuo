package k8sjobs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
)

// jobNameLabel is the label the Job controller puts on every pod of a Job,
// naming the Job.
const jobNameLabel = "job-name"

// changesQueue is how many changed Job names wait for the worker; a change
// that finds the queue full is dropped, since the worker reads every Job it
// follows again at its next check.
const changesQueue = 256

// listWait is how long Watch waits for the first list of the worker's Jobs and
// their pods: the API server answers it in a moment, so a list still missing
// then is one it refuses, most likely for a Role that does not allow it.
const listWait = time.Minute

// Jobs implements ports.Jobs on the Kubernetes API, in the worker's own
// namespace.
type Jobs struct {
	clientset kubernetes.Interface
	settings  Settings
	changes   chan string
	// jobLister and podLister read the watch's copy of the worker's Jobs and
	// their pods; nil until the watch's first list is done.
	jobLister batchlisters.JobLister
	podLister corelisters.PodLister
	// machines tells since when each pod the watch delivers has its machine.
	machines machines
	// listWait is how long Watch waits for the first list of the Jobs and pods.
	listWait time.Duration
}

var (
	_ ports.Jobs         = (*Jobs)(nil)
	_ ports.PodAddresses = (*Jobs)(nil)
	_ ports.JobPods      = (*Jobs)(nil)
)

// New returns the adapter over clientset.
func New(clientset kubernetes.Interface, settings Settings) *Jobs {
	return &Jobs{clientset: clientset, settings: settings, changes: make(chan string, changesQueue),
		machines: machines{since: map[types.UID]time.Time{}}, listWait: listWait}
}

// selector selects the Jobs this worker created, and their pods.
func (j *Jobs) selector() string { return recipe.WorkerLabel + "=" + j.settings.WorkerID }

// Watch watches the worker's Jobs and pods until ctx ends, keeping a copy of
// each one the watch delivers and since when each pod has its machine, and
// sending the name of a Job whose Job or pods changed on Changes once the copy
// holds the change. It returns once the watch's first list is done and noted;
// Observe and PodAddresses read the copy from then on. It fails when ctx ends
// first, or when the first list is not done within listWait, naming the grants
// the worker's Role must give.
func (j *Jobs) Watch(ctx context.Context) error {
	factory := informers.NewSharedInformerFactoryWithOptions(j.clientset, 10*time.Minute,
		informers.WithNamespace(j.settings.Namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = j.selector() }))
	jobInformer := factory.Batch().V1().Jobs().Informer()
	podInformer := factory.Core().V1().Pods().Informer()
	send := func(name string) {
		if name == "" {
			return
		}
		select {
		case j.changes <- name:
		default:
		}
	}
	jobName := func(obj any) string {
		if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			obj = tomb.Obj
		}
		switch o := obj.(type) {
		case *batchv1.Job:
			return o.Name
		case *corev1.Pod:
			return o.Labels[jobNameLabel]
		}
		return ""
	}
	handler := cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { send(jobName(obj)) },
		UpdateFunc: func(_, obj any) { send(jobName(obj)) },
		DeleteFunc: func(obj any) { send(jobName(obj)) },
	}
	jobsNoted, err := jobInformer.AddEventHandler(handler)
	if err != nil {
		return fmt.Errorf("watch the worker's Jobs: %w", err)
	}
	// What a change of a pod says of its machine is noted before the change
	// wakes the reader of Changes, so the read that follows finds it.
	podsNoted, err := podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			j.sawPod(nil, obj)
			handler.AddFunc(obj)
		},
		UpdateFunc: func(old, obj any) {
			j.sawPod(old, obj)
			handler.UpdateFunc(old, obj)
		},
		DeleteFunc: func(obj any) {
			j.machines.forget(obj)
			handler.DeleteFunc(obj)
		},
	})
	if err != nil {
		return fmt.Errorf("watch the pods of the worker's Jobs: %w", err)
	}
	jobLister, podLister := factory.Batch().V1().Jobs().Lister(), factory.Core().V1().Pods().Lister()
	factory.Start(ctx.Done())
	listed, cancel := context.WithTimeout(ctx, j.listWait)
	defer cancel()
	if !cache.WaitForCacheSync(listed.Done(), jobsNoted.HasSynced, podsNoted.HasSynced) {
		if ctx.Err() != nil {
			return fmt.Errorf("watch the worker's Jobs: %w", ctx.Err())
		}
		return fmt.Errorf("the worker's Jobs and their pods in %s were not listed within %s: the worker's Role must allow list and watch on jobs and on pods",
			j.settings.Namespace, j.listWait)
	}
	j.jobLister, j.podLister = jobLister, podLister
	return nil
}

// sawPod notes since when the pod obj is has its machine; old is the pod
// before the change, nil for one the watch shows for the first time.
func (j *Jobs) sawPod(old, obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	before, _ := old.(*corev1.Pod)
	j.machines.saw(before, pod)
}

// copiedPods returns the pods of the Job of the name the watch's copy holds,
// by name, and false before the watch's first list is done.
func (j *Jobs) copiedPods(name string) ([]*corev1.Pod, bool) {
	if j.podLister == nil {
		return nil, false
	}
	pods, err := j.podLister.Pods(j.settings.Namespace).List(labels.SelectorFromSet(labels.Set{jobNameLabel: name}))
	if err != nil {
		return nil, false
	}
	return sortedByName(pods), true
}

// sortedByName orders pods by name, as the API server lists them, so every read
// of a Job's pods sees them in the same order.
func sortedByName(pods []*corev1.Pod) []*corev1.Pod {
	return slices.SortedFunc(slices.Values(pods), func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
}

// PodAddresses returns the IP address of every pod of the Job of the name
// that is still running or about to: a finished pod's address may already
// belong to another pod. It reads the watch's copy of the pods, and reads
// them live when that copy shows no address yet, as for a pod the watch has
// not seen get one.
func (j *Jobs) PodAddresses(ctx context.Context, job string) ([]string, error) {
	if pods, ok := j.copiedPods(job); ok {
		if addrs := addressesOf(pods); len(addrs) > 0 {
			return addrs, nil
		}
	}
	live, err := j.podsOf(ctx, job)
	if err != nil {
		return nil, err
	}
	return addressesOf(live), nil
}

func addressesOf(pods []*corev1.Pod) []string {
	var out []string
	for _, p := range pods {
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, ip := range p.Status.PodIPs {
			out = append(out, ip.IP)
		}
		if len(p.Status.PodIPs) == 0 && p.Status.PodIP != "" {
			out = append(out, p.Status.PodIP)
		}
	}
	return out
}

// LivePod implements ports.JobPods on the watch's copies of the worker's own
// Jobs and their pods. The pod's owner reference has to name one of those Jobs,
// by its UID, as the pod's controller, as the Job controller writes it: the
// label with the Job's name is also on the pod of a deleted Job while a new Job
// of that name runs. A pod that is being deleted lives until it is gone, so what
// it sends while it stops is still its attempt's.
func (j *Jobs) LivePod(pod telemetry.Pod) (telemetry.Sender, bool) {
	if j.podLister == nil || pod.Namespace != j.settings.Namespace {
		return telemetry.Sender{}, false
	}
	held, err := j.podLister.Pods(j.settings.Namespace).Get(pod.Name)
	if err != nil || string(held.UID) != pod.UID || held.Status.Phase == corev1.PodSucceeded || held.Status.Phase == corev1.PodFailed {
		return telemetry.Sender{}, false
	}
	owner := metav1.GetControllerOf(held)
	if owner == nil {
		return telemetry.Sender{}, false
	}
	job, err := j.jobLister.Jobs(j.settings.Namespace).Get(owner.Name)
	if err != nil || job.UID != owner.UID {
		return telemetry.Sender{}, false
	}
	return telemetry.Sender{Pod: held.Name, Job: job.Name, Attempt: job.Annotations[annotationAttempt], PodCreated: held.CreationTimestamp.Time}, true
}

// Changes receives the name of a Job whose Job or pods changed.
func (j *Jobs) Changes() <-chan string { return j.changes }

// Create creates the Job r describes, or adopts the Job of its name when that
// Job carries the worker's label and every label of the recipe and was made
// for the same attempt; one that does not is ports.ErrNameTaken. most is as far
// as memory kills raise the Job's memory. The Job it returns has the local time as
// its creation time when the API answers none.
func (j *Jobs) Create(ctx context.Context, att string, intent uint64, r recipe.Recipe, task *protocol.TaskAttempt, most pkgmodel.JobAmounts) (ports.HeldJob, bool, error) {
	settings := j.settings
	settings.Sizes = settings.Sizes.UpTo(most)
	job := JobOf(settings, r, att, intent, time.Now())
	if task != nil {
		job.Annotations[annotationTaskAttempt] = encodeTaskAttempt(*task)
	}
	created, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).Create(ctx, job, metav1.CreateOptions{})
	if err == nil {
		return createdJob(created), false, nil
	}
	if !k8serrors.IsAlreadyExists(err) {
		return ports.HeldJob{}, false, fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	existing, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).Get(ctx, job.Name, metav1.GetOptions{})
	if err != nil {
		return ports.HeldJob{}, false, fmt.Errorf("read Job %s, which exists: %w", job.Name, err)
	}
	for k, v := range job.Labels {
		if existing.Labels[k] != v {
			return ports.HeldJob{}, false, fmt.Errorf("%w: Job %s carries %s=%q, not %q", ports.ErrNameTaken, job.Name, k, existing.Labels[k], v)
		}
	}
	if other := existing.Annotations[annotationAttempt]; other != att {
		return ports.HeldJob{}, false, fmt.Errorf("%w: Job %s is attempt %q's, not %q's", ports.ErrNameTaken, job.Name, other, att)
	}
	return createdJob(existing), true, nil
}

// createdJob is the Job job as heldJobOf describes it, created now when it
// carries no creation time.
func createdJob(job *batchv1.Job) ports.HeldJob {
	held := heldJobOf(job)
	if held.CreatedAt.IsZero() {
		held.CreatedAt = time.Now()
	}
	return held
}

// Observe returns what the watch's copy holds of the Job of the name and its
// pods, with no request to the API server. It reads them live (ObserveLive)
// before the watch's first list is done, and when the copy holds no Job of
// the name: one created a moment ago that the watch has not delivered yet,
// one that is gone, or one the watch leaves out, without the worker's label.
// The pods of a Job the worker adopted (Adopt) carry no worker label, so the
// copy holds none of them: they are listed live.
func (j *Jobs) Observe(ctx context.Context, name string) (attempt.Observation, error) {
	if j.jobLister == nil {
		return j.ObserveLive(ctx, name)
	}
	job, err := j.jobLister.Jobs(j.settings.Namespace).Get(name)
	if err != nil {
		return j.ObserveLive(ctx, name)
	}
	if job.Annotations[annotationAdopted] == "true" {
		pods, err := j.podsOf(ctx, name)
		if err != nil {
			return attempt.Observation{}, err
		}
		return j.observationOf(job, pods), nil
	}
	pods, ok := j.copiedPods(name)
	if !ok {
		return j.ObserveLive(ctx, name)
	}
	return j.observationOf(job, pods), nil
}

// ObserveLive reads the Job of the name and its pods from the API server: a
// Get of the Job and a List of the pods labelled with its name.
func (j *Jobs) ObserveLive(ctx context.Context, name string) (attempt.Observation, error) {
	job, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		job = nil
	case err != nil:
		return attempt.Observation{}, fmt.Errorf("read Job %s: %w", name, err)
	}
	pods, err := j.podsOf(ctx, name)
	if err != nil {
		return attempt.Observation{}, err
	}
	return j.observationOf(job, pods), nil
}

// observationOf turns job, nil when it is gone, and its pods into an
// Observation.
func (j *Jobs) observationOf(job *batchv1.Job, pods []*corev1.Pod) attempt.Observation {
	var o attempt.Observation
	if job != nil {
		o.JobPresent, o.JobDeleting = true, job.DeletionTimestamp != nil
		for _, c := range job.Status.Conditions {
			if c.Status != corev1.ConditionTrue {
				continue
			}
			switch c.Type {
			case batchv1.JobComplete:
				o.JobSucceeded = true
			case batchv1.JobFailed:
				o.JobFailed, o.JobFailureReason = true, c.Reason
			}
		}
	}
	for _, p := range pods {
		pod := podOf(p)
		pod.HasMachineAt = j.machines.of(p)
		if p.Labels[recipe.WorkerLabel] != j.settings.WorkerID {
			// The watch never delivers a pod without the worker's label.
			pod.HasMachineAt = pod.ScheduledAt
		}
		o.Pods = append(o.Pods, pod)
	}
	return o
}

// podsOf lists the pods of the Job of the name from the API server, by name.
func (j *Jobs) podsOf(ctx context.Context, name string) ([]*corev1.Pod, error) {
	list, err := j.clientset.CoreV1().Pods(j.settings.Namespace).List(ctx, metav1.ListOptions{LabelSelector: jobNameLabel + "=" + name})
	if err != nil {
		return nil, fmt.Errorf("list the pods of Job %s: %w", name, err)
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	return sortedByName(pods), nil
}

// containersOf splits the containers of a pod of the worker's Job by what they
// are of its recipe: the init containers, the main container and the stage-out
// step. In the pod of a recipe with outputs the stage-out step is the pod's own
// main container, so the recipe's is the last init container. stageOut is nil
// for a recipe with no output, and main for a pod with no container.
func containersOf(spec *corev1.PodSpec) (inits []corev1.Container, main, stageOut *corev1.Container) {
	inits = spec.InitContainers
	if len(spec.Containers) == 0 {
		return inits, nil, nil
	}
	main = &spec.Containers[0]
	if last := len(inits) - 1; main.Name == recipe.StageOutContainer && last >= 0 {
		return inits[:last], &inits[last], main
	}
	return inits, main, nil
}

// podOf reads a pod of the worker's Job, its containers as containersOf splits
// them.
func podOf(p *corev1.Pod) attempt.Pod {
	out := attempt.Pod{Name: p.Name, Phase: string(p.Status.Phase), Reason: p.Status.Reason, Message: p.Status.Message,
		Deleting: p.DeletionTimestamp != nil, MachineName: p.Spec.NodeName, ScheduledAt: scheduledAt(p),
		NoMachineReason: noMachineReason(p)}
	inits, main, stageOut := containersOf(&p.Spec)
	for _, c := range inits {
		out.Inits = append(out.Inits, containerOf(c, p.Status.InitContainerStatuses))
	}
	switch {
	case stageOut != nil:
		out.Main = containerOf(*main, p.Status.InitContainerStatuses)
		out.StageOut = new(containerOf(*stageOut, p.Status.ContainerStatuses))
	case main != nil:
		out.Main = containerOf(*main, p.Status.ContainerStatuses)
	}
	return out
}

// containerOf is the container of a pod that spec describes, as its status in
// statuses shows it.
func containerOf(spec corev1.Container, statuses []corev1.ContainerStatus) attempt.Container {
	c := attempt.Container{Name: spec.Name}
	if limit, ok := spec.Resources.Limits[corev1.ResourceMemory]; ok {
		c.MemoryLimit = limit.String()
	}
	for _, s := range statuses {
		if s.Name != spec.Name {
			continue
		}
		if r := s.State.Running; r != nil {
			at := r.StartedAt.Time
			c.StartedAt = &at
		}
		if t := s.State.Terminated; t != nil {
			c.Terminated, c.ExitCode, c.Reason, c.Message = true, t.ExitCode, t.Reason, t.Message
			c.StartedAt, c.FinishedAt = timeGiven(t.StartedAt), timeGiven(t.FinishedAt)
		}
		if w := s.State.Waiting; w != nil {
			c.WaitingReason, c.WaitingMessage = w.Reason, w.Message
		}
	}
	return c
}

// timeGiven is the time Kubernetes gives, nil when it gives none. A container it
// cannot find any more is shown terminated with neither a start nor an end, and
// the kubelet writes a time the container runtime left out, such as the start of
// a container that could not start, as the first second of 1970.
func timeGiven(t metav1.Time) *time.Time {
	if t.IsZero() || t.Unix() == 0 {
		return nil
	}
	return &t.Time
}

// Delete deletes the Job, its pods first; a Job that is gone is no error.
func (j *Jobs) Delete(ctx context.Context, name string) error {
	policy := metav1.DeletePropagationForeground
	err := j.clientset.BatchV1().Jobs(j.settings.Namespace).Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &policy})
	if err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("delete Job %s: %w", name, err)
	}
	return nil
}

// ReadLog opens the log of the container of the name, init or main, of the
// Job's first pod by name, which it finds in the watch's copy, or lists live
// when the copy holds none, as a stream the caller reads as it goes; a Job
// with no pod has an empty log.
func (j *Jobs) ReadLog(ctx context.Context, name, container string) (io.ReadCloser, error) {
	pods, ok := j.copiedPods(name)
	if !ok || len(pods) == 0 {
		var err error
		if pods, err = j.podsOf(ctx, name); err != nil {
			return nil, err
		}
		if len(pods) == 0 {
			return io.NopCloser(strings.NewReader("")), nil
		}
	}
	return j.ReadPodLog(ctx, pods[0].Name, container)
}

// Judge notes on the Job what the worker judged of the attempt.
func (j *Jobs) Judge(ctx context.Context, name string, judged attempt.Judged) error {
	raw, err := json.Marshal(judgedJSON{Ending: string(judged.Ending), Text: judged.Text})
	if err != nil {
		return fmt.Errorf("encode the judgement of Job %s: %w", name, err)
	}
	return j.annotate(ctx, name, annotationJudged, string(raw))
}

// Seal writes the exit record on the Job.
func (j *Jobs) Seal(ctx context.Context, name string, rec attempt.Record) error {
	raw, err := encode(recordToJSON(rec))
	if err != nil {
		return fmt.Errorf("encode the exit record of Job %s: %w", name, err)
	}
	return j.annotate(ctx, name, annotationExit, string(raw))
}

// encode is v in JSON with <, > and & unescaped, so they cost one byte each, as
// attempt.TextCost counts them.
func encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// MarkStored notes on the Job when execution-controller stored its record.
func (j *Jobs) MarkStored(ctx context.Context, name string, at time.Time) error {
	return j.annotate(ctx, name, annotationExitStoredAt, at.UTC().Format(time.RFC3339Nano))
}

func (j *Jobs) annotate(ctx context.Context, name, key, value string) error {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{key: value}}})
	if err != nil {
		return err
	}
	if _, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("note %s on Job %s: %w", key, name, err)
	}
	return nil
}

// List returns every Job of the worker with its notes; a Job whose notes do
// not parse is listed with what parses.
func (j *Jobs) List(ctx context.Context) ([]ports.HeldJob, error) {
	list, err := j.clientset.BatchV1().Jobs(j.settings.Namespace).List(ctx, metav1.ListOptions{LabelSelector: j.selector()})
	if err != nil {
		return nil, fmt.Errorf("list the worker's Jobs: %w", err)
	}
	out := make([]ports.HeldJob, 0, len(list.Items))
	for _, job := range list.Items {
		out = append(out, heldJobOf(&job))
	}
	return out, nil
}

// heldJobOf is the Job job as its notes and its pod template describe it; a note
// that does not parse is left out.
func heldJobOf(job *batchv1.Job) ports.HeldJob {
	a := job.Annotations
	h := ports.HeldJob{Name: job.Name, Attempt: a[annotationAttempt], Run: job.Labels[recipe.RunLabel], CreatedAt: job.CreationTimestamp.Time,
		StopOnStartError: a[annotationStopOnStartError] == "true",
		SizeKey: jobsize.Key{Project: a[annotationProject], Group: pkgmodel.SizeGroup(a[annotationSizeGroup]),
			MemoryAsked: a[annotationMemoryAsked] == "true", MemoryRaised: a[annotationMemoryRaised] == "true",
			AtMaximum: a[annotationAtMaximum] == "true"}}
	if _, main, _ := containersOf(&job.Spec.Template.Spec); main != nil {
		h.MemoryLimitBytes = main.Resources.Limits.Memory().Value()
	}
	h.Intent, _ = strconv.ParseUint(a[annotationIntent], 10, 64)
	h.Inputs = decodeFiles(a[annotationInputs])
	h.Outputs = decodeFiles(a[annotationOutputs])
	h.Limits.Machine = seconds(a[annotationMachineTimeout])
	h.Limits.Start = seconds(a[annotationStartTimeout])
	h.Limits.Deadline = seconds(a[annotationDeadline])
	h.Task = decodeTaskAttempt(a[annotationTaskAttempt])
	if raw := a[annotationJudged]; raw != "" {
		var jj judgedJSON
		if err := json.Unmarshal([]byte(raw), &jj); err == nil && jj.Ending != "" {
			h.Judged = &attempt.Judged{Ending: pkgmodel.WorkerEnding(jj.Ending), Text: jj.Text}
		}
	}
	if raw := a[annotationExit]; raw != "" {
		var rj recordJSON
		if err := json.Unmarshal([]byte(raw), &rj); err == nil {
			rec := rj.toDomain()
			h.Sealed = &rec
		}
	}
	if at, err := time.Parse(time.RFC3339Nano, a[annotationExitStoredAt]); err == nil {
		h.StoredAt = &at
	}
	return h
}

// Adopt adopts for att the Job job describes, which the worker did not
// create: an execution-controller of an earlier version created it itself. It
// reads the Job of job's name; one it adopted for att already is adopted
// again with the notes it carries, so two answers of one Claim at once (a
// check and a stop) agree. It adopts any other only when it carries no worker
// label, every label job names and an active deadline; then one merge patch,
// which the API server refuses when the Job changed since the read, labels
// the Job with the worker's id, notes the attempt, intent, the Job's deadline
// as both its start timeout and its deadline and no machine timeout, so both
// count from its creation, a stop on a start error, and
// that the worker adopted it (annotationAdopted), whose pods carry no worker
// label, so Observe reads them live, and gives it the time-to-live of the
// worker's own Jobs (jobTTL). A patch the API server refuses for a change
// since the read is tried again from the read, so an adoption that lost the
// race to another of the same attempt finds the Job adopted.
func (j *Jobs) Adopt(ctx context.Context, att string, intent uint64, job protocol.AdoptableJob) (ports.HeldJob, bool, error) {
	if job.Name == "" {
		return ports.HeldJob{}, false, nil
	}
	var held ports.HeldJob
	var adopted bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var err error
		held, adopted, err = j.adoptOnce(ctx, att, intent, job)
		return err
	})
	if err != nil {
		return ports.HeldJob{}, false, fmt.Errorf("adopt Job %s: %w", job.Name, err)
	}
	return held, adopted, nil
}

// adoptOnce is one read and, when the Job may be adopted, one patch of Adopt;
// it returns the API server's conflict as it is.
func (j *Jobs) adoptOnce(ctx context.Context, att string, intent uint64, job protocol.AdoptableJob) (ports.HeldJob, bool, error) {
	jobs := j.clientset.BatchV1().Jobs(j.settings.Namespace)
	existing, err := jobs.Get(ctx, job.Name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		return ports.HeldJob{}, false, nil
	case err != nil:
		return ports.HeldJob{}, false, fmt.Errorf("read the Job: %w", err)
	}
	if existing.Labels[recipe.WorkerLabel] == j.settings.WorkerID && existing.Annotations[annotationAdopted] == "true" &&
		existing.Annotations[annotationAttempt] == att {
		return heldJobOf(existing), true, nil
	}
	if _, labelled := existing.Labels[recipe.WorkerLabel]; labelled ||
		existing.Spec.ActiveDeadlineSeconds == nil || *existing.Spec.ActiveDeadlineSeconds <= 0 {
		return ports.HeldJob{}, false, nil
	}
	for k, v := range job.Labels {
		if existing.Labels[k] != v {
			return ports.HeldJob{}, false, nil
		}
	}
	deadline := strconv.FormatInt(*existing.Spec.ActiveDeadlineSeconds, 10)
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"resourceVersion": existing.ResourceVersion,
			"labels":          map[string]string{recipe.WorkerLabel: j.settings.WorkerID},
			"annotations": map[string]string{
				annotationAttempt:          att,
				annotationIntent:           strconv.FormatUint(intent, 10),
				annotationStartTimeout:     deadline,
				annotationDeadline:         deadline,
				annotationStopOnStartError: "true",
				annotationAdopted:          "true",
			}},
		"spec": map[string]any{"ttlSecondsAfterFinished": jobTTL(j.settings)},
	})
	if err != nil {
		return ports.HeldJob{}, false, err
	}
	adopted, err := jobs.Patch(ctx, job.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return ports.HeldJob{}, false, err
	}
	return heldJobOf(adopted), true, nil
}

func seconds(s string) time.Duration {
	n, _ := strconv.ParseUint(s, 10, 32)
	return time.Duration(n) * time.Second
}

// judgedJSON is the JSON form of the judgement noted on a Job.
type judgedJSON struct {
	Ending string `json:"ending"`
	Text   string `json:"text,omitempty"`
}

// recordJSON is the JSON form of an exit record sealed on a Job.
type recordJSON struct {
	Version      uint32          `json:"version"`
	Attempt      string          `json:"attempt"`
	Intent       uint64          `json:"intent"`
	DoneUpTo     uint64          `json:"done_up_to,omitempty"`
	Ending       string          `json:"ending"`
	Refusal      string          `json:"refusal,omitempty"`
	PlatformText string          `json:"platform_text,omitempty"`
	Containers   []containerJSON `json:"containers,omitempty"`
	Output       []outputJSON    `json:"output,omitempty"`
	LogLocation  string          `json:"log_location,omitempty"`
	ResultBlock  string          `json:"result_block,omitempty"`
	LastLines    string          `json:"last_lines,omitempty"`
	JobSucceeded bool            `json:"job_succeeded,omitempty"`
	Files        []fileJSON      `json:"files,omitempty"`
	// CustomerLog is where the attempt's full log lies in the customer's
	// bucket, and CustomerLogComplete whether that copy is complete there.
	CustomerLog         string        `json:"customer_log,omitempty"`
	CustomerLogComplete bool          `json:"customer_log_complete,omitempty"`
	Telemetry           telemetryJSON `json:"telemetry,omitzero"`
	Digest              string        `json:"digest"`
}

type containerJSON struct {
	Name       string     `json:"name"`
	Init       bool       `json:"init,omitempty"`
	Terminated bool       `json:"terminated,omitempty"`
	ExitCode   int32      `json:"exit_code"`
	Reason     string     `json:"reason,omitempty"`
	Message    string     `json:"message,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	// ResultBlock is the result block an init container printed.
	ResultBlock string `json:"result_block,omitempty"`
}

// fileJSON is what became of one file, as a sealed record holds it.
type fileJSON struct {
	File     string `json:"file"`
	Output   bool   `json:"output,omitempty"`
	State    string `json:"state"`
	Detail   string `json:"detail,omitempty"`
	Location string `json:"location,omitempty"`
}

type outputJSON struct {
	Container string `json:"container"`
	Bytes     uint64 `json:"bytes"`
	Complete  bool   `json:"complete"`
}

func recordToJSON(r attempt.Record) recordJSON {
	out := recordJSON{Version: 1, Attempt: r.Attempt, Intent: r.Intent, DoneUpTo: r.DoneUpTo, Ending: string(r.Ending),
		Refusal: string(r.Refusal), PlatformText: r.PlatformText, LogLocation: r.LogLocation, ResultBlock: r.ResultBlock,
		LastLines: r.LastLines, JobSucceeded: r.JobSucceeded, Digest: r.Digest, CustomerLog: r.CustomerLog,
		CustomerLogComplete: r.CustomerLogComplete, Telemetry: telemetryToJSON(r)}
	for _, c := range r.Containers {
		out.Containers = append(out.Containers, containerJSON{Name: c.Name, Init: c.Init, Terminated: c.Terminated, ExitCode: c.ExitCode,
			Reason: c.Reason, Message: c.Message, StartedAt: c.StartedAt, FinishedAt: c.FinishedAt, ResultBlock: c.ResultBlock})
	}
	for _, f := range r.Files {
		out.Files = append(out.Files, fileJSON{File: f.File, Output: f.Output, State: string(f.State), Detail: f.Detail, Location: f.Location})
	}
	for _, o := range r.Output {
		out.Output = append(out.Output, outputJSON(o))
	}
	return out
}

func (r recordJSON) toDomain() attempt.Record {
	out := attempt.Record{Attempt: r.Attempt, Intent: r.Intent, DoneUpTo: r.DoneUpTo, Ending: pkgmodel.WorkerEnding(r.Ending),
		Refusal: pkgmodel.WorkerRefusal(r.Refusal), PlatformText: r.PlatformText, LogLocation: r.LogLocation,
		ResultBlock: r.ResultBlock, LastLines: r.LastLines, JobSucceeded: r.JobSucceeded, Digest: r.Digest,
		CustomerLog: r.CustomerLog, CustomerLogComplete: r.CustomerLogComplete}
	r.Telemetry.addTo(&out)
	for _, c := range r.Containers {
		out.Containers = append(out.Containers, attempt.ContainerEnd{Name: c.Name, Init: c.Init, Terminated: c.Terminated,
			ExitCode: c.ExitCode, Reason: c.Reason, Message: c.Message, StartedAt: c.StartedAt, FinishedAt: c.FinishedAt,
			ResultBlock: c.ResultBlock})
	}
	for _, f := range r.Files {
		out.Files = append(out.Files, attempt.FileEnd{File: f.File, Output: f.Output, State: pkgmodel.WorkerFileState(f.State),
			Detail: f.Detail, Location: f.Location})
	}
	for _, o := range r.Output {
		out.Output = append(out.Output, attempt.OutputTotal(o))
	}
	return out
}
