// Package k8sjobs is the worker's Kubernetes adapter: it builds the Job a
// recipe describes, creates or adopts it, reads it and its pods from the
// watch's copy or live, reads the main container's log, notes the worker's
// facts and the sealed exit record on the Job, deletes it, and watches the
// worker's Jobs and pods for changes, keeping a copy of them. Kubernetes'
// words stay here: an Observation carries them to the worker's domain, which
// turns them into plain words.
package k8sjobs

import (
	"encoding/json"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/adapters/stage"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
	// Steps is how the worker's stage-in and stage-out steps run.
	Steps Steps
	// TelemetryURL is the address of the worker's telemetry port
	// (WORKER_TELEMETRY_URL), to which mask's telemetry process sends the node
	// telemetry of a task's attempt.
	TelemetryURL string
	// Rules say which inputs reach the pod only once their stamp matched
	// (rules.Rules.Stamped), which their links name.
	Rules rules.Rules
	// ScratchSizeLimitBytes is the size limit of each scratch folder's
	// emptyDir (WORKER_SCRATCH_SIZE_LIMIT): Kubernetes evicts a pod whose
	// folder outgrows it.
	ScratchSizeLimitBytes int64
	// Sizes are how much CPU and memory each container of a Job requests and may
	// use (WORKER_JOB_SIZES, WORKER_PROJECT_JOB_SIZES).
	Sizes jobsize.Settings
	// MaskPatterns are the extra patterns mask masks in the output of each
	// container with a secret role (WORKER_MASK_PATTERNS), Go regular
	// expressions; none sets no value.
	MaskPatterns []string
	// CheckPoll is how often RunCheckJob reads a check Job's pod; 3 seconds
	// when unset.
	CheckPoll time.Duration
}

// Steps is how the worker's stage-in and stage-out steps run in a Job's pod:
// from the worker's own image (WORKER_IMAGE), reaching the file port at URL
// (WORKER_FILE_URL) through links Links makes.
type Steps struct {
	Image string
	URL   string
	Links filelink.Signer
}

// The worker's notes on a Job: the attempt it runs, the intent the worker holds
// it for (the Run it created it for, or the Claim it adopted it for), the
// recipe's time limits, what the worker judged before it deleted the Job to end
// the attempt, the sealed exit record and when execution-controller stored it.
const (
	annotationAttempt = "continuo-worker/attempt"
	annotationIntent  = "continuo-worker/intent"
	// annotationMachineTimeout is the recipe's machine timeout; a Job whose
	// start timeout and deadline count from its creation has no such note.
	annotationMachineTimeout   = "continuo-worker/machine-timeout-seconds"
	annotationStartTimeout     = "continuo-worker/start-timeout-seconds"
	annotationDeadline         = "continuo-worker/deadline-seconds"
	annotationStopOnStartError = "continuo-worker/stop-on-start-error"
	annotationJudged           = "continuo-worker/judged"
	annotationExit             = "continuo-worker/exit"
	annotationExitStoredAt     = "continuo-worker/exit-stored-at"
	// annotationOutputs lists the recipe's outputs, so a restarted worker
	// knows which ones the attempt's exit record says what became of, and
	// how to stamp each.
	annotationOutputs = "continuo-worker/outputs"
	// annotationInputs lists the recipe's inputs, so a restarted worker knows
	// which one the Job does not run without.
	annotationInputs = "continuo-worker/inputs"
	// annotationAdopted marks a Job the worker adopted for an attempt it
	// claimed, which an execution-controller of an earlier version created:
	// its pods carry no worker label, so the watch's copy holds none of them.
	annotationAdopted = "continuo-worker/adopted"
	// annotationProject names the project whose secret roles the worker
	// mapped for the Job's containers (recipe.Job.Project), on every Job of a
	// recipe that names one, a check Job's included. The chart's admission
	// policy reads it: a Job gets only the Secrets worker.secretRoles maps for
	// the project it names, and a Job that names none gets no Secret.
	annotationProject = "continuo-worker/project"
	// annotationSizeGroup names the size group the sizes of the Job's containers
	// were looked up by, beside its project, so a restarted worker still names
	// both when Kubernetes kills one for its memory. A Job of a recipe that names
	// no group has no such note.
	annotationSizeGroup = "continuo-worker/size-group"
	// annotationMemoryAsked is "true" on a Job whose node asks for its memory
	// itself (recipe.Job.Asked), so a restarted worker still says who can raise it.
	annotationMemoryAsked = "continuo-worker/memory-asked"
	// annotationMemoryRaised is "true" on a Job whose memory the worker raised for
	// the memory kills before its attempt, and annotationAtMaximum on a task's Job
	// whose memory limit is its project's maximum Job size or above it. The Job
	// keeps both as they were when it was created, so a worker that restarted, or
	// whose maximum an admin changed since, still names the right cause.
	annotationMemoryRaised = "continuo-worker/memory-raised"
	annotationAtMaximum    = "continuo-worker/at-max-job-size"
)

// withProject adds the note of the project r names to annotations, and
// nothing when r names none.
func withProject(annotations map[string]string, r recipe.Recipe) map[string]string {
	if r.Job.Project != "" {
		annotations[annotationProject] = r.Job.Project
	}
	return annotations
}

// stageRoot is where the stage steps mount each scratch folder they move a
// file in or out of: <stageRoot>/<scratch folder>.
const stageRoot = "/stage"

// lastResortMargin is how much longer than the worker's debugging window
// (Settings.JobTTL) Kubernetes' own time-to-live of a finished Job is: a
// week, so Kubernetes removes a Job only when the worker never deleted it.
const lastResortMargin = 7 * 24 * time.Hour

// jobTTL is Kubernetes' own time-to-live of a finished Job the worker holds,
// in seconds: lastResortMargin past the worker's debugging window.
func jobTTL(s Settings) int32 {
	return int32((s.JobTTL + lastResortMargin).Seconds())
}

// nonrootUID is the user continuo's own images run as.
const nonrootUID = int64(65532)

// podTokenLifetime is how long a pod token lasts. The kubelet writes a new one
// into the pod once 80% of that time has passed.
const podTokenLifetime = time.Hour

// JobOf returns the Job r describes for attempt, created at now for Run
// intent intent: its labels, the worker's label and the Job network label
// (recipe.JobNetworkLabel) on the Job and its pod, the worker's notes (the
// project r names among them), no retry inside Kubernetes, the longest the Job
// may exist, its wait for a machine included, as the Job's active deadline
// (recipe.Job.Lifetime), Kubernetes' own time-to-live a week past the worker's
// debugging window, a pod with the recipe's deadline as its own (podSpec), that
// never restarts and runs under
// the Job ServiceAccount with no token for the Kubernetes API and with
// Kubernetes' Restricted settings, an emptyDir for each scratch folder, the pod
// token and the address of the worker's telemetry port in the main container of
// a task's Job (withPodToken, withTelemetryProcess), and each
// container with the security context of its profile and the CPU and memory of
// its size, raised for the memory kills before the attempt (withSizes). A recipe with inputs gets
// the stage-in step right after its mask-setup step or first (stageInPlace);
// one with outputs, which no task's recipe has, runs every container of its own
// as an init container and gets the stage-out step as the pod's main container,
// with no pod token, so it runs once the recipe's last container succeeded.
// Each step's links work until the Job's deadline.
func JobOf(s Settings, r recipe.Recipe, attempt string, intent uint64, now time.Time) *batchv1.Job {
	labels := maps.Clone(r.Job.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	for _, label := range recipe.WorkerSetLabels {
		labels[label] = s.WorkerID
	}
	podLabels := maps.Clone(labels)
	backoffLimit, ttl := int32(0), jobTTL(s)
	lifetime := r.Job.Lifetime()
	deadline := int64(lifetime / time.Second)
	annotations := map[string]string{
		annotationAttempt:          attempt,
		annotationIntent:           strconv.FormatUint(intent, 10),
		annotationStartTimeout:     strconv.FormatUint(uint64(r.Job.StartTimeoutSeconds), 10),
		annotationDeadline:         strconv.FormatUint(uint64(r.Job.DeadlineSeconds), 10),
		annotationStopOnStartError: strconv.FormatBool(r.Job.StopOnStartError),
	}
	if r.Job.MachineTimeoutSeconds > 0 {
		annotations[annotationMachineTimeout] = strconv.FormatUint(uint64(r.Job.MachineTimeoutSeconds), 10)
	}
	if r.Job.SizeGroup != "" {
		annotations[annotationSizeGroup] = string(r.Job.SizeGroup)
	}
	key := s.Sizes.KeyOf(r.Job)
	for note, holds := range map[string]bool{annotationMemoryAsked: key.MemoryAsked, annotationMemoryRaised: key.MemoryRaised, annotationAtMaximum: key.AtMaximum} {
		if holds {
			annotations[note] = "true"
		}
	}
	if len(r.Inputs) > 0 {
		annotations[annotationInputs] = encodeInputs(r.Inputs)
	}
	if len(r.Outputs) > 0 {
		annotations[annotationOutputs] = encodeOutputs(r.Outputs)
	}
	expires := now.Add(lifetime)
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: r.Job.Name, Namespace: s.Namespace, Labels: labels, Annotations: withProject(annotations, r),
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &deadline,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec:       podSpec(s, r, attempt, expires),
			},
		},
	}
}

// podSpec is the pod of r's Job, with links that work until expires. The
// recipe's deadline is the pod's own active deadline, which the kubelet counts
// from the moment the pod's machine took it: a pod that waited for its machine
// has all of its time to start and run.
func podSpec(s Settings, r recipe.Recipe, attempt string, expires time.Time) corev1.PodSpec {
	noToken, nonRoot := false, true
	deadline, grace := int64(r.Job.DeadlineSeconds), int64(workerprotocol.PodStopGrace.Seconds())
	spec := corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		ActiveDeadlineSeconds:         &deadline,
		TerminationGracePeriodSeconds: &grace,
		ServiceAccountName:            s.JobServiceAccount,
		AutomountServiceAccountToken:  &noToken,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:   &nonRoot,
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}
	for _, name := range r.Scratch {
		spec.Volumes = append(spec.Volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: resource.NewQuantity(s.ScratchSizeLimitBytes, resource.BinarySI)}}})
	}
	secrets := secretVolumes(r, s.Rules.SecretRoles)
	spec.Volumes = append(spec.Volumes, secrets.volumes...)
	for _, c := range r.Containers {
		out := container(c, s.Rules.SecretRoles, r.Job.Project)
		withSecrets(&out, c, secrets, s.MaskPatterns)
		if c.Init || len(r.Outputs) > 0 {
			spec.InitContainers = append(spec.InitContainers, out)
			continue
		}
		if r.Job.Kind == recipe.KindTask {
			withPodToken(&spec, &out)
			withTelemetryProcess(&out, s.TelemetryURL)
		}
		spec.Containers = append(spec.Containers, out)
	}
	if len(r.Inputs) > 0 {
		spec.InitContainers = slices.Insert(spec.InitContainers, stageInPlace(r), stepContainer(s, r, attempt, expires, false))
	}
	if len(r.Outputs) > 0 {
		spec.Containers = append(spec.Containers, stepContainer(s, r, attempt, expires, true))
	}
	withSizes(&spec, s.Sizes, r.Job)
	return spec
}

// withSizes gives each container of spec, the pod of the Job j, what it
// requests and may use of CPU and memory (jobsize.Settings.Of). A request of
// zero is written, because Kubernetes gives a container that names a limit and
// no request a request equal to the limit.
func withSizes(spec *corev1.PodSpec, sizes jobsize.Settings, j recipe.Job) {
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			size := sizes.Of(j, containers[i].Name)
			containers[i].Resources = corev1.ResourceRequirements{
				Requests: resourceList(size.CPURequest, size.MemoryRequest),
				Limits:   resourceList(size.CPULimit, size.MemoryLimit),
			}
		}
	}
}

// resourceList is cpu, in thousandths of a core, and memory, in bytes, as a
// container's requests or limits hold them; a nil value is left out.
func resourceList(cpu, memory *int64) corev1.ResourceList {
	out := corev1.ResourceList{}
	if cpu != nil {
		out[corev1.ResourceCPU] = *resource.NewMilliQuantity(*cpu, resource.DecimalSI)
	}
	if memory != nil {
		format := resource.BinarySI
		if *memory%1024 != 0 {
			format = resource.DecimalSI
		}
		out[corev1.ResourceMemory] = *resource.NewQuantity(*memory, format)
	}
	return out
}

// withPodToken gives main, the main container of a task's pod, the pod token:
// spec gets a projected volume whose one source is a ServiceAccount token for
// continuo's worker, which the kubelet fetches before the pod's first container
// starts and writes at recipe.PodTokenFile, readable by the user of any image,
// and main mounts it read-only. The mount is the whole folder, since the kubelet
// never writes again into a file mounted alone. The Job itself holds no token.
func withPodToken(spec *corev1.PodSpec, main *corev1.Container) {
	seconds, readable := int64(podTokenLifetime.Seconds()), int32(0o444)
	spec.Volumes = append(spec.Volumes, corev1.Volume{Name: recipe.PodTokenVolume, VolumeSource: corev1.VolumeSource{
		Projected: &corev1.ProjectedVolumeSource{DefaultMode: &readable, Sources: []corev1.VolumeProjection{
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience: telemetry.TokenAudience, ExpirationSeconds: &seconds, Path: path.Base(recipe.PodTokenFile)}}}}}})
	main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{
		Name: recipe.PodTokenVolume, MountPath: path.Dir(recipe.PodTokenFile), ReadOnly: true})
}

// withTelemetryProcess asks for mask's telemetry process in main, the main
// container of a task's pod: mask starts it when recipe.TelemetryURLEnv gives
// it url, the address of the worker's telemetry port. The value comes after
// every other one, so it is the one main gets whatever the mapping of a secret
// role names: the process sends the pod token to that address.
func withTelemetryProcess(main *corev1.Container, url string) {
	main.Env = append(main.Env, corev1.EnvVar{Name: recipe.TelemetryURLEnv, Value: url})
}

// stageInPlace is the place of the stage-in step among the init containers of
// r's pod: right after r's mask-setup step when r starts with it and it mounts
// no folder an input is staged into, and first otherwise. A pod's network may
// block its connections until it knows the pod's address, which Kubernetes
// before 1.36 publishes only with the status that shows the first container
// started; mask-setup needs no network, so that time passes while it runs. The
// step never runs after a container that mounts the folder of an input, so
// each finds its inputs, and no input replaces a program mask-setup copied.
func stageInPlace(r recipe.Recipe) int {
	first := r.Containers[0]
	if !first.Init || first.Name != recipe.MaskSetupContainer {
		return 0
	}
	if slices.ContainsFunc(first.Mounts, func(m recipe.Mount) bool {
		return slices.ContainsFunc(r.Inputs, func(f recipe.File) bool { return f.Scratch == m.Scratch })
	}) {
		return 0
	}
	return 1
}

// stepContainer is the stage-in step (out false), which reads every input of
// r into its scratch folder, or the stage-out step, which hands every output
// to the worker. It runs the worker's image as continuo's own images run, and
// mounts each scratch folder it moves a file in or out of at
// <stageRoot>/<folder>, read-only for stage-out. Each file's link names the
// Job, the attempt, the file and the direction, and, for an input the rules
// say must match its stamp (rules.Rules.Stamped), the stamp name it must
// match; it works until expires.
func stepContainer(s Settings, r recipe.Recipe, attempt string, expires time.Time, out bool) corev1.Container {
	files, name, command := r.Inputs, recipe.StageInContainer, "stage-in"
	if out {
		files, name, command = r.Outputs, recipe.StageOutContainer, "stage-out"
	}
	stamped := map[string]bool{}
	if !out {
		stamped = s.Rules.Stamped(r)
	}
	var listed []stage.File
	var folders []string
	for _, f := range files {
		link := filelink.Link{Job: r.Job.Name, Attempt: attempt, File: f.ID, Out: out, CacheKey: f.CacheKey, Expires: expires}
		if stamped[f.ID] {
			link.Stamped, link.StampName = true, f.StampName
		}
		token := s.Steps.Links.Token(link)
		listed = append(listed, stage.File{ID: f.ID, URL: strings.TrimRight(s.Steps.URL, "/") + filelink.Path + token,
			Path: path.Join(stageRoot, f.Scratch, f.Name), Optional: f.Optional})
		if !slices.Contains(folders, f.Scratch) {
			folders = append(folders, f.Scratch)
		}
	}
	c := recipe.Container{Name: name, Image: s.Steps.Image, Command: []string{"worker", command},
		Env: []recipe.EnvVar{{Name: stage.Env, Value: stage.Encode(listed)}}, Profile: recipe.ProfileNonroot}
	for _, folder := range folders {
		c.Mounts = append(c.Mounts, recipe.Mount{Scratch: folder, Path: path.Join(stageRoot, folder), ReadOnly: out})
	}
	return container(c, nil, "")
}

// fileNote is one file as the Job's inputs or outputs note lists it: its id,
// whether it is optional and, for an output, the name the worker stamps it
// under and whether it is an archive.
type fileNote struct {
	ID        string     `json:"id"`
	Optional  bool       `json:"optional,omitempty"`
	StampName *stampNote `json:"stamp_name,omitempty"`
	Archive   bool       `json:"archive,omitempty"`
}

type stampNote struct {
	Release string `json:"release,omitempty"`
	Path    string `json:"path"`
}

// encodeInputs is the Job's note of the recipe's inputs: each one's id and
// whether it is optional.
func encodeInputs(inputs []recipe.File) string {
	notes := make([]fileNote, 0, len(inputs))
	for _, f := range inputs {
		notes = append(notes, fileNote{ID: f.ID, Optional: f.Optional})
	}
	return encodeNotes(notes)
}

// encodeOutputs is the Job's note of the recipe's outputs: each one's id,
// whether it is optional, the name it is stamped under, when it names one,
// and whether it is an archive.
func encodeOutputs(outputs []recipe.File) string {
	notes := make([]fileNote, 0, len(outputs))
	for _, f := range outputs {
		note := fileNote{ID: f.ID, Optional: f.Optional, Archive: f.Archive}
		if f.StampName.Named() {
			note.StampName = &stampNote{Release: f.StampName.Release, Path: f.StampName.Path}
		}
		notes = append(notes, note)
	}
	return encodeNotes(notes)
}

func encodeNotes(notes []fileNote) string {
	// A fileNote always marshals.
	raw, _ := json.Marshal(notes)
	return string(raw)
}

// decodeFiles reads the Job's note of files; a note that does not parse lists
// none.
func decodeFiles(raw string) []recipe.File {
	var notes []fileNote
	if raw == "" || json.Unmarshal([]byte(raw), &notes) != nil {
		return nil
	}
	out := make([]recipe.File, 0, len(notes))
	for _, n := range notes {
		f := recipe.File{ID: n.ID, Optional: n.Optional, Archive: n.Archive}
		if n.StampName != nil {
			f.StampName = recipe.StampName{Release: n.StampName.Release, Path: n.StampName.Path}
		}
		out = append(out, f)
	}
	return out
}

// container is the container c of a recipe of project, with each of its
// roles as roles map it for project: a role mapped without keys is the whole
// Secret (envFrom), in the recipe's order, so the later of two Secrets that
// hold a key gives its value; a role mapped with keys is each key as a value
// Kubernetes reads from that key of that Secret, and the mapping's plain
// values. The container's own plain values come after every role's, so a
// mapping never overrides a value the recipe sets. A Secret must exist; the
// worker writes only its name and never reads a value. Every role is mapped,
// since the rules refuse a recipe with a role its project does not map
// (rules.Rules.Check) before the worker builds its Job.
func container(c recipe.Container, roles secretroles.Map, project string) corev1.Container {
	out := corev1.Container{Name: c.Name, Image: c.Image, ImagePullPolicy: corev1.PullIfNotPresent,
		Command: c.Command, SecurityContext: securityContext(c.Profile)}
	for _, role := range c.Roles {
		mapping, ok := roles.Find(project, role)
		if !ok {
			continue
		}
		if len(mapping.Keys) == 0 {
			out.EnvFrom = append(out.EnvFrom, corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: mapping.Secret}}})
		}
		for _, k := range mapping.Keys {
			out.Env = append(out.Env, corev1.EnvVar{Name: k.Env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: mapping.Secret}, Key: k.Key}}})
		}
		for _, v := range mapping.Values {
			out.Env = append(out.Env, corev1.EnvVar{Name: v.Env, Value: v.Value})
		}
	}
	for _, e := range c.Env {
		out.Env = append(out.Env, corev1.EnvVar{Name: e.Name, Value: e.Value})
	}
	for _, m := range c.Mounts {
		out.VolumeMounts = append(out.VolumeMounts, corev1.VolumeMount{Name: m.Scratch, MountPath: m.Path, ReadOnly: m.ReadOnly})
	}
	return out
}

// secretMounts are the volumes through which a pod's containers read their
// roles' Secrets as files, and which volume each role of the recipe's project
// is mounted from.
type secretMounts struct {
	volumes []corev1.Volume
	byRole  map[recipe.Role]string
}

// secretVolumes are the Secret volumes of r's pod: one for each Secret, with
// the keys its mapping names, of a role a container of r carries, named
// recipe.SecretVolumePrefix and a number in the order the roles first appear,
// readable by every user and mounted read-only. A role mapped without keys
// gives the whole Secret, one mapped with keys only those keys; a plain value
// of a mapping is no Secret and has no volume. Two containers, or two roles,
// with one Secret and the same keys share its volume. The worker writes only
// the Secret's name and never reads a value: mask reads the files, inside the
// pod.
func secretVolumes(r recipe.Recipe, roles secretroles.Map) secretMounts {
	out := secretMounts{byRole: map[recipe.Role]string{}}
	seen := map[string]string{}
	readable := int32(0o444)
	for _, c := range r.Containers {
		for _, role := range c.Roles {
			if _, done := out.byRole[role]; done {
				continue
			}
			mapping, ok := roles.Find(r.Job.Project, role)
			if !ok {
				continue
			}
			source := corev1.SecretVolumeSource{SecretName: mapping.Secret, DefaultMode: &readable}
			for _, k := range mapping.Keys {
				source.Items = append(source.Items, corev1.KeyToPath{Key: k.Key, Path: k.Key})
			}
			id := mapping.Secret
			for _, item := range source.Items {
				id += "\x00" + item.Key
			}
			name, shared := seen[id]
			if !shared {
				name = recipe.SecretVolumePrefix + strconv.Itoa(len(out.volumes))
				seen[id] = name
				out.volumes = append(out.volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: &source}})
			}
			out.byRole[role] = name
		}
	}
	return out
}

// withSecrets mounts, in out, the Secret of each role of c, read-only, where
// mask reads it (recipe.Role.SecretsFolder), and, when c carries a role and
// patterns are set, sets the extra masking patterns mask reads
// (recipe.MaskPatternsEnv), as a JSON list, after every other value. A
// container without a role gets neither.
func withSecrets(out *corev1.Container, c recipe.Container, secrets secretMounts, patterns []string) {
	for _, role := range c.Roles {
		if name, ok := secrets.byRole[role]; ok {
			out.VolumeMounts = append(out.VolumeMounts, corev1.VolumeMount{Name: name, MountPath: role.SecretsFolder(), ReadOnly: true})
		}
	}
	if len(c.Roles) > 0 && len(patterns) > 0 {
		// A list of strings always marshals.
		raw, _ := json.Marshal(patterns)
		out.Env = append(out.Env, corev1.EnvVar{Name: recipe.MaskPatternsEnv, Value: string(raw)})
	}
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
