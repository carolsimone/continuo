// Package attempt is the worker's model of one attempt it runs: what a read
// of its Job and pods shows (Observation), how the worker describes the
// attempt's ending in a word of the worker_ending vocabulary, the sealed exit
// record it sends (Record) and its "done up to" (Ledger). It holds no
// Kubernetes types: the worker's Kubernetes adapter fills an Observation from
// the API, and the words it turns Kubernetes' words into are the only ones
// that leave the worker.
package attempt

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
)

// Pod phases as Kubernetes reports them.
const (
	PhaseSucceeded = "Succeeded"
	PhaseFailed    = "Failed"
	PhaseUnknown   = "Unknown"
)

// Container is what Kubernetes shows of one container of a pod.
type Container struct {
	Name string
	// StartedAt is when the container started running; nil until it has, and
	// when Kubernetes gives no start time of a container that ended.
	StartedAt *time.Time
	// Terminated is true once the container exited; ExitCode, Reason,
	// Message and FinishedAt then say how. FinishedAt stays nil when
	// Kubernetes gives no end time.
	Terminated bool
	ExitCode   int32
	Reason     string
	Message    string
	FinishedAt *time.Time
	// WaitingReason and WaitingMessage say why the container is not running.
	WaitingReason  string
	WaitingMessage string
	// MemoryLimit is how much memory the container may use, as Kubernetes
	// writes it ("2Gi"); empty for a container with no limit.
	MemoryLimit string
}

// Pod is what Kubernetes shows of one pod of the attempt's Job.
type Pod struct {
	Name    string
	Phase   string
	Reason  string
	Message string
	// Deleting is true once the pod carries a deletion timestamp.
	Deleting bool
	// MachineName names the machine the pod runs on, empty until it has one.
	MachineName string
	// HasMachineAt is since when the pod has its machine by the worker's
	// watch: the moment it showed it or, for a pod whose machine the watch did
	// not see arrive, ScheduledAt. It is zero until the watch showed the
	// machine: a live read can run ahead of that, and a read of the watch's
	// copy too, which holds a change an instant before the worker notes when it
	// came.
	HasMachineAt time.Time
	// ScheduledAt is since when the pod has its machine by Kubernetes, in whole
	// seconds.
	ScheduledAt time.Time
	// NoMachineReason is Kubernetes' own reason why the pod has no machine,
	// such as "0/3 nodes are available: 3 Insufficient memory."; empty while it
	// has given none and once the pod has a machine.
	NoMachineReason string
	Inits           []Container
	// Main is the recipe's main container.
	Main Container
	// StageOut is the worker's stage-out step, which runs once the recipe's
	// main container succeeded; nil in the pod of a recipe with no outputs.
	StageOut *Container
}

// Finished reports whether the pod can never run again.
func (p Pod) Finished() bool { return p.Phase == PhaseSucceeded || p.Phase == PhaseFailed }

// started reports whether a container of the pod, init or main, has started.
func (p Pod) started() bool {
	for _, c := range append(append([]Container{}, p.Inits...), p.Main) {
		if c.StartedAt != nil || c.Terminated {
			return true
		}
	}
	return false
}

// Observation is what one read showed of an attempt: its Job, when it
// exists, and every pod the Job created.
type Observation struct {
	JobPresent bool
	// JobDeleting is true once the Job carries a deletion timestamp.
	JobDeleting bool
	// JobSucceeded and JobFailed are the Job's success and failure
	// conditions; JobFailureReason is the failure condition's reason.
	JobSucceeded     bool
	JobFailed        bool
	JobFailureReason string
	Pods             []Pod
}

// Started reports whether a container of a pod, init or main, has started:
// the attempt is past the wait for a machine, image pulls and configuration.
// The start timeout runs until then.
func (o Observation) Started() bool { return slices.ContainsFunc(o.Pods, Pod.started) }

// MainRunningSince returns when a pod's main container started, and whether
// one has.
func (o Observation) MainRunningSince() (time.Time, bool) {
	for _, p := range o.Pods {
		if p.Main.StartedAt != nil {
			return *p.Main.StartedAt, true
		}
	}
	return time.Time{}, false
}

// StageOutRan reports whether a pod's stage-out step started: the recipe's
// containers all succeeded.
func (o Observation) StageOutRan() bool {
	for _, p := range o.Pods {
		if p.StageOut != nil && (p.StageOut.StartedAt != nil || p.StageOut.Terminated) {
			return true
		}
	}
	return false
}

// Ended reports whether the attempt has ended: no pod of it can run again,
// and either a pod of it succeeded, after which the Job never runs another
// (the worker's Jobs need one completion), or the Job accounts for the end:
// it finished, or it is being deleted or gone. A pod that failed waits for
// the Job's own condition, whose reason tells whether the Job's deadline
// ended it, and so does a pod that succeeded while being deleted, as the Job
// controller deletes the pod at the Job's deadline. A Job that holds no pod
// and has not finished is still creating one.
func (o Observation) Ended() bool {
	for _, p := range o.Pods {
		if !p.Finished() {
			return false
		}
	}
	return o.succeededOnItsOwn() || !o.JobPresent || o.JobDeleting || o.JobSucceeded || o.JobFailed
}

// succeededOnItsOwn reports whether a pod of the attempt succeeded while no
// one was deleting it: every container ran to its end and exited 0.
func (o Observation) succeededOnItsOwn() bool {
	for _, p := range o.Pods {
		if p.Phase == PhaseSucceeded && !p.Deleting {
			return true
		}
	}
	return false
}

// Decided reports whether the attempt reached its own end, though a pod of it
// may not have finished yet: the container that decides it exited (the main
// container, or an init container that failed), or the Job finished. A stop
// that arrives after it does not change how the attempt ended.
func (o Observation) Decided() bool {
	return o.JobSucceeded || o.JobFailed || o.decidingContainer() != nil
}

// startErrors are the waiting reasons Kubernetes never resolves by itself,
// with the ending each one stands for.
var startErrors = map[string]pkgmodel.WorkerEnding{
	"ErrImagePull":             pkgmodel.WorkerEndingImagePullFailed,
	"ImagePullBackOff":         pkgmodel.WorkerEndingImagePullFailed,
	"InvalidImageName":         pkgmodel.WorkerEndingInvalidImage,
	createContainerConfigError: pkgmodel.WorkerEndingMissingConfig,
	"CreateContainerError":     pkgmodel.WorkerEndingCreateFailed,
}

// IsStartError reports whether reason, a container's waiting reason, is a
// start condition Kubernetes never resolves by itself.
func IsStartError(reason string) bool {
	_, ok := startErrors[reason]
	return ok
}

// createContainerConfigError is the waiting reason of a container the kubelet
// could not configure: a Secret or ConfigMap it reads is missing, or its
// image's user cannot be run under runAsNonRoot (imageUserText).
const createContainerConfigError = "CreateContainerConfigError"

// The kubelet's messages for an image it refuses under runAsNonRoot: one that
// names its user by name, which it cannot check is not root, and one that runs
// as root.
const (
	nonNumericUserPrefix = "container has runAsNonRoot and image has non-numeric user ("
	nonNumericUserEnd    = "), cannot verify user is non-root"
	rootUserPrefix       = "container has runAsNonRoot and image will run as root"
)

// StartError returns the ending of a container, init or main, waiting on a
// start condition that never resolves by itself, with its text: Kubernetes'
// reason and message, after a plain sentence for an image whose user
// Kubernetes cannot run as a user other than root (image_user). ok is false
// when there is none.
func (o Observation) StartError() (ending pkgmodel.WorkerEnding, text string, ok bool) {
	for _, p := range o.Pods {
		containers := append(append([]Container{}, p.Inits...), p.Main)
		if p.StageOut != nil {
			containers = append(containers, *p.StageOut)
		}
		for _, c := range containers {
			e, found := startErrors[c.WaitingReason]
			if !found {
				continue
			}
			kubernetes := joinReason(c.WaitingReason, c.WaitingMessage)
			if c.WaitingReason == createContainerConfigError {
				if sentence, isUser := imageUserText(c); isUser {
					return pkgmodel.WorkerEndingImageUser, sentence + " (" + kubernetes + ")", true
				}
			}
			return e, kubernetes, true
		}
	}
	return "", "", false
}

// imageUserText returns what is wrong with the image of c, and how to fix it,
// when the kubelet refused c because its image names its user by name or runs
// as root; isUser is false for any other refusal.
func imageUserText(c Container) (sentence string, isUser bool) {
	const fix = "a number other than 0, in the image (for example USER 1000)"
	if rest, ok := strings.CutPrefix(c.WaitingMessage, nonNumericUserPrefix); ok {
		if user, _, ok := strings.Cut(rest, nonNumericUserEnd); ok {
			return fmt.Sprintf("the image of container %s names its user %q by name, so Kubernetes cannot check that it is not root: name the user by number, %s",
				c.Name, user, fix), true
		}
	}
	if strings.HasPrefix(c.WaitingMessage, rootUserPrefix) {
		return fmt.Sprintf("the image of container %s runs as root (user 0, or no USER): name a user by number, %s", c.Name, fix), true
	}
	return "", false
}

// Judged is how the worker judged an attempt it ended itself, by deleting its
// Job: a start error, one of its time limits (Limits.Passed) or a stop
// execution-controller asked for, with its text. The worker notes it on the
// Job before it deletes the Job, so a restarted worker ends the attempt with
// the same word.
type Judged struct {
	Ending pkgmodel.WorkerEnding
	Text   string
}

// Bounded returns j with its text within MaxPlatformTextBytes, keeping its
// start: the note on the Job and the exit record carry the same text.
func (j Judged) Bounded() Judged {
	j.Text = keepStart(j.Text, MaxPlatformTextBytes)
	return j
}

// jobGoneText is the text of an attempt whose Job someone else deleted and
// whose pods say nothing of why.
const jobGoneText = "the Job is gone from Kubernetes: someone other than the worker deleted it before the worker recorded how the attempt ended"

// Kubernetes words Ending reads.
const (
	reasonDeadlineExceeded = "DeadlineExceeded"
	reasonOOMKilled        = "OOMKilled"
	reasonEvicted          = "Evicted"
)

// Exit codes of a container ended by a signal: 143 is SIGTERM, 137 SIGKILL.
const (
	exitSIGTERM = 143
	exitSIGKILL = 137
)

// Ending describes how an attempt that ended ended, and the text Kubernetes
// gave for it. What the worker judged when it ended the attempt itself
// stands; otherwise, in this order: a pod that succeeded on its own (none,
// though the Job controller, which checks the deadline before the completion,
// may have marked the Job's deadline a moment after); a deadline, the pod's own
// or the Job's; a container killed for its memory (killedForMemory), whose text
// names the Job by what its size was looked up by and the limit
// (jobsize.Key.KilledText), or is the pod's for a container with no limit, with a
// word of its own when the task's Job can get no more memory
// (jobsize.Key.CanGetNoMore); the pod evicted; the exit of the container that decides the attempt (the main
// container once it terminated, else the first init container that failed:
// killed_by_signal for a signal's exit code, none otherwise); the Job's success;
// a Job gone that the worker did not delete (vanished, with the pod's text, else
// jobGoneText); and a node lost with the pod.
func (o Observation) Ending(judged *Judged, key jobsize.Key) (pkgmodel.WorkerEnding, string) {
	if judged != nil {
		return judged.Ending, judged.Text
	}
	podText := ""
	for _, p := range o.Pods {
		if podText == "" {
			podText = p.Message
		}
	}
	if o.succeededOnItsOwn() {
		return pkgmodel.WorkerEndingNone, podText
	}
	if o.ranPastDeadline() {
		return pkgmodel.WorkerEndingDeadlineExceeded, podText
	}
	deciding := o.decidingContainer()
	if killed := o.killedForMemory(deciding); killed != nil {
		ending := pkgmodel.WorkerEndingOutOfMemory
		if key.CanGetNoMore(killed.Name) {
			ending = pkgmodel.WorkerEndingOutOfMemoryAtMaximum
		}
		return ending, cmp.Or(key.KilledText(killed.Name, killed.MemoryLimit), podText)
	}
	for _, p := range o.Pods {
		if p.Reason == reasonEvicted {
			return pkgmodel.WorkerEndingEvicted, p.Message
		}
	}
	if deciding != nil {
		if deciding.ExitCode == exitSIGTERM || deciding.ExitCode == exitSIGKILL {
			return pkgmodel.WorkerEndingKilledBySignal, podText
		}
		return pkgmodel.WorkerEndingNone, podText
	}
	if o.JobSucceeded {
		return pkgmodel.WorkerEndingNone, podText
	}
	if !o.JobPresent {
		if podText == "" {
			podText = jobGoneText
		}
		return pkgmodel.WorkerEndingVanished, podText
	}
	return pkgmodel.WorkerEndingNodeLost, podText
}

// killedForMemory returns the container Kubernetes killed for its memory:
// deciding, the container that decides the attempt, or the stage-out step of a
// pod whose recipe's containers all succeeded; nil when neither was.
func (o Observation) killedForMemory(deciding *Container) *Container {
	if deciding == nil {
		return nil
	}
	if deciding.Reason == reasonOOMKilled {
		return deciding
	}
	if p := o.mainEnded(); p != nil && p.Main.ExitCode == 0 && p.StageOut != nil && p.StageOut.Reason == reasonOOMKilled {
		return p.StageOut
	}
	return nil
}

// ranPastDeadline reports whether Kubernetes ended the attempt at a deadline:
// the kubelet a pod at the pod's own, which counts from the moment the machine
// took the pod, or the Job controller the Job at its own.
func (o Observation) ranPastDeadline() bool {
	return o.JobFailureReason == reasonDeadlineExceeded ||
		slices.ContainsFunc(o.Pods, func(p Pod) bool { return p.Phase == PhaseFailed && p.Reason == reasonDeadlineExceeded })
}

// LogContainer names the container whose log stands for the attempt's: the
// recipe's main container once it started, else the init container whose
// failure kept it from starting; "" when neither did. A pod whose main
// container never ran printed its cause in that init container's log.
func (o Observation) LogContainer() string {
	for _, p := range o.Pods {
		if p.Main.StartedAt != nil || p.Main.Terminated {
			return p.Main.Name
		}
	}
	if c := o.decidingContainer(); c != nil {
		return c.Name
	}
	return ""
}

// decidingContainer returns the container whose end stands for the
// attempt's: a pod's main container once it terminated, else the first init
// container that failed; nil when no container ended so.
func (o Observation) decidingContainer() *Container {
	if p := o.mainEnded(); p != nil {
		return &p.Main
	}
	for i := range o.Pods {
		for j := range o.Pods[i].Inits {
			if c := &o.Pods[i].Inits[j]; c.Terminated && c.ExitCode != 0 {
				return c
			}
		}
	}
	return nil
}

// joinReason renders a Kubernetes reason and message as "reason: message",
// or whichever of the two is set.
func joinReason(reason, message string) string {
	switch {
	case reason == "":
		return message
	case message == "":
		return reason
	default:
		return reason + ": " + message
	}
}
