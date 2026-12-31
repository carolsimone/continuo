package model

import (
	"fmt"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// ExitRecord is the worker's sealed exit record of one attempt, as
// execution-controller reads it: how the attempt ended, in a word of the
// worker_ending vocabulary, and what each container showed. The worker only
// describes; what the record means is decided here (Facts, then Classify).
type ExitRecord struct {
	Ending pkgmodel.WorkerEnding
	// Refusal is why the worker refused the Run, or a required input of its
	// recipe, when Ending is refused.
	Refusal pkgmodel.WorkerRefusal
	// PlatformText is what Kubernetes, or the worker, said about the ending.
	PlatformText string
	// Containers lists every container of the pod in the order they run.
	Containers []ContainerEnd
	// ResultBlock is the text the main container printed between the result
	// block markers, and LastLines its last lines, long runs of rows cut.
	ResultBlock string
	LastLines   string
	// JobSucceeded is true when the Job reported success.
	JobSucceeded bool
	// LogLocation is where execution-controller stored its copy of the
	// attempt's log, which the worker hands over only for an attempt that
	// failed.
	LogLocation string
	// CustomerLog is where the customer's bucket holds the attempt's full
	// log, and CustomerLogComplete whether that copy is complete.
	CustomerLog         string
	CustomerLogComplete bool
	// Digest identifies the record, so a repeated record is recognised.
	Digest string
	// Intent is the number of the intent the record answers (a Run, the Claim
	// the worker adopted the attempt's Job for, or the Claim or the StopRun of
	// an attempt the worker holds nothing of), and DoneUpTo the worker's "done
	// up to" sent with a record that has no Job.
	Intent   uint64
	DoneUpTo uint64
	// Files says what became of each file the recipe names: each input the
	// worker's stage-in step reported on, then each output.
	Files []FileEnd
	// Telemetry is the attempt's moments, where its pod ran and how much memory it
	// might use. The record tells them once more, so a Progress that was not stored
	// takes nothing with it: only the start of the node's code is missing when
	// NodeTelemetry has no split.
	// NodeTelemetry is what the rest of the attempt's node telemetry adds up to,
	// nil when the record tells nothing of it.
	Telemetry     workerconn.Telemetry
	NodeTelemetry *pkgmodel.NodeTelemetry
}

// FileEnd says what became of one file an attempt's recipe names: its id,
// whether it is an output, a word of the worker_file_state vocabulary, why
// an input was not staged or an output not stored, and where an output was
// stored.
type FileEnd struct {
	File     string
	Output   bool
	State    pkgmodel.WorkerFileState
	Detail   string
	Location string
}

// ParseCacheInput is the id a dbt task's recipe gives its parse cache, the
// optional input the worker stages into the dbt container's target folder.
const ParseCacheInput = "parse-cache"

// ParseCacheHydrated and ParseCacheDegraded are the parse cache states an
// attempt records (AttemptFacts.ParseCache), which reach run-controller as
// task_attempts.parse_cache: hydrated when the worker staged the parse cache,
// degraded when the attempt ran without it, dbt parsing the project in full.
const (
	ParseCacheHydrated = "hydrated"
	ParseCacheDegraded = "degraded"
)

// parseCacheFacts sets f's parse cache state from what became of the
// recipe's parse cache: ParseCacheHydrated once the worker staged it,
// ParseCacheDegraded, with why, otherwise; a record that names no parse
// cache sets nothing.
func (r ExitRecord) parseCacheFacts(f *AttemptFacts) {
	for _, file := range r.Files {
		if file.Output || file.File != ParseCacheInput {
			continue
		}
		switch file.State {
		case pkgmodel.WorkerFileStateStaged:
			f.ParseCache, f.ParseCacheReason = ParseCacheHydrated, ""
		case pkgmodel.WorkerFileStateAbsent:
			f.ParseCache, f.ParseCacheReason = ParseCacheDegraded, "no parse cache is stored for this image"
		default:
			f.ParseCache, f.ParseCacheReason = ParseCacheDegraded, file.Detail
		}
	}
}

// ContainerEnd is what one container of the attempt's pod showed.
type ContainerEnd struct {
	Name       string
	Init       bool
	Terminated bool
	ExitCode   int32
	Reason     string
	Message    string
	StartedAt  *time.Time
	FinishedAt *time.Time
	// ResultBlock is the text an init container printed between the result
	// block markers; the main container's is the record's ResultBlock.
	ResultBlock string
}

// InitResultBlock is the result block the init container of the name
// printed, empty when the record names no such init container or it printed
// none.
func (r ExitRecord) InitResultBlock(name string) string {
	for _, c := range r.Containers {
		if c.Init && c.Name == name {
			return c.ResultBlock
		}
	}
	return ""
}

// FailureBlock is the result block that says why the attempt failed: the main
// container's or, when an init container failed and so kept it from starting,
// that container's. A dependents check's is left out: ReadDependentsCheck
// decides what it says of the attempt.
func (r ExitRecord) FailureBlock() string {
	for _, c := range r.Containers {
		if c.Init && c.Terminated && c.ExitCode != 0 {
			if c.Name == DependentsCheckContainer {
				return ""
			}
			return c.ResultBlock
		}
	}
	return r.ResultBlock
}

// decidedEndings are the worker's endings that stand for a failure reason
// execution-controller decides outright: the worker ended the attempt itself
// or found its Job missing, and a stop asked for later does not change it,
// except where stoppedByWorker says the stop ended it.
var decidedEndings = map[pkgmodel.WorkerEnding]pkgmodel.FailureReason{
	pkgmodel.WorkerEndingVanished:        pkgmodel.FailureReasonJobMissing,
	pkgmodel.WorkerEndingLaunchFailed:    pkgmodel.FailureReasonCreateFailed,
	pkgmodel.WorkerEndingImagePullFailed: pkgmodel.FailureReasonImagePull,
	pkgmodel.WorkerEndingInvalidImage:    pkgmodel.FailureReasonInvalidImage,
	pkgmodel.WorkerEndingMissingConfig:   pkgmodel.FailureReasonMissingConfig,
	pkgmodel.WorkerEndingImageUser:       pkgmodel.FailureReasonImageUser,
	pkgmodel.WorkerEndingCreateFailed:    pkgmodel.FailureReasonCreateContainer,
	pkgmodel.WorkerEndingMachineTimeout:  pkgmodel.FailureReasonMachineTimeout,
	pkgmodel.WorkerEndingStartTimeout:    pkgmodel.FailureReasonStartTimeout,
	pkgmodel.WorkerEndingNameTaken:       pkgmodel.FailureReasonJobNameCollision,
	pkgmodel.WorkerEndingRefused:         pkgmodel.FailureReasonRecipeRefused,
	pkgmodel.WorkerEndingUnknownAttempt:  pkgmodel.FailureReasonAttemptLost,
}

// refusalReasons are the refusals that stand for a failure reason of their
// own: the worker could not take the Run in time (start_by_passed), could not
// judge its start-by time (clock_off) or was not ready (not_ready: one of its
// checks kept it from work), so no Job of it ran and a retry can pass. Every
// other refusal is a rule the recipe breaks, recipe_refused, which a retry
// cannot fix.
var refusalReasons = map[pkgmodel.WorkerRefusal]pkgmodel.FailureReason{
	pkgmodel.WorkerRefusalStartByPassed: pkgmodel.FailureReasonWorkerOffline,
	pkgmodel.WorkerRefusalClockOff:      pkgmodel.FailureReasonWorkerNotReady,
	pkgmodel.WorkerRefusalNotReady:      pkgmodel.FailureReasonWorkerNotReady,
}

// classifiedEndings are the worker's endings that stand for a failure reason
// the worker read off Kubernetes' words, which Classify reads after a decided
// reason and before the exit code (AttemptFacts.EndingReason). none and killed_by_signal
// leave the reason to the exit code, and stopped makes the attempt stopped
// (stoppedByWorker).
var classifiedEndings = map[pkgmodel.WorkerEnding]pkgmodel.FailureReason{
	pkgmodel.WorkerEndingNone:                 "",
	pkgmodel.WorkerEndingKilledBySignal:       "",
	pkgmodel.WorkerEndingStopped:              "",
	pkgmodel.WorkerEndingOutOfMemory:          pkgmodel.FailureReasonOOMKilled,
	pkgmodel.WorkerEndingOutOfMemoryAtMaximum: pkgmodel.FailureReasonOOMKilledAtMaximum,
	pkgmodel.WorkerEndingStepOutOfMemory:      pkgmodel.FailureReasonStepOOMKilled,
	pkgmodel.WorkerEndingEvicted:              pkgmodel.FailureReasonEvicted,
	pkgmodel.WorkerEndingDeadlineExceeded:     pkgmodel.FailureReasonDeadlineExceeded,
	pkgmodel.WorkerEndingNodeLost:             pkgmodel.FailureReasonNodeLost,
}

// KilledForMemory reports whether an attempt that failed for reason had a container
// killed at its memory limit: one of the Job's own, also at the project's maximum Job
// size, or one of continuo's own steps. The worker's sentence then names the Job, the
// limit and what raises it.
func KilledForMemory(reason pkgmodel.FailureReason) bool {
	switch reason {
	case pkgmodel.FailureReasonOOMKilled, pkgmodel.FailureReasonOOMKilledAtMaximum, pkgmodel.FailureReasonStepOOMKilled:
		return true
	}
	return false
}

// ReasonOfEnding returns the failure reason the worker's ending e stands
// for, "" when the exit code decides, and whether e is a word
// execution-controller knows. An ending that a stop explains (stoppedByWorker)
// ends the attempt stopped instead, whatever reason it stands for alone.
func ReasonOfEnding(e pkgmodel.WorkerEnding) (pkgmodel.FailureReason, bool) {
	if reason, ok := decidedEndings[e]; ok {
		return reason, true
	}
	reason, ok := classifiedEndings[e]
	return reason, ok
}

// Facts returns what the record shows of the attempt: its node telemetry
// (Telemetry and NodeTelemetry), the main container's start, the end of the
// container that decides the attempt (the main container once it terminated,
// else the first init container that failed), the first container that exited
// non-zero, the failure reason the ending stands for (decided outright, or
// read by Classify against a stop as Kubernetes' words are), and the message:
// the record's platform text for an ending the worker decided outright and for
// a container killed at its memory limit, else what the deciding container said
// (endMessage), else the record's platform text. An ending
// execution-controller does not know leaves the reason to the exit code. The
// parse cache's state is read from the record's files
// (parseCacheFacts), and so are a required input the worker's stage-in step
// did not stage and an output the worker did not store (fileFacts). A main
// container that failed naming one of fullRefreshReasons, seedLoadMacroReasons
// or loadRefusedReasons on its termination message (the container's message)
// decides the attempt's reason, as continuo-dbt names why it refused a seed's
// load, and so does the first init container that failed naming one of
// compiledCodeReasons, as continuo-dbt in a compile's compile container names
// why it could not write the compiled code archive; Deployment.Observe keeps
// that reason only for an attempt that runs that step.
func (r ExitRecord) Facts(stopRequested bool) AttemptFacts {
	f := AttemptFacts{JobSucceeded: r.JobSucceeded, WorkerStop: WorkerStopOwnEnd, Telemetry: r.Telemetry, NodeTelemetry: r.NodeTelemetry}
	r.parseCacheFacts(&f)
	reason, _ := ReasonOfEnding(r.Ending)
	if byRefusal, ok := refusalReasons[r.Refusal]; ok && r.Ending == pkgmodel.WorkerEndingRefused {
		reason = byRefusal
	}
	if r.stoppedByWorker(stopRequested) {
		f.WorkerStop, reason = WorkerStopStopped, ""
	}
	if decidedEnding(r.Ending) {
		f.Reason = reason
	} else {
		f.EndingReason = reason
	}
	var main *ContainerEnd
	for i := range r.Containers {
		if !r.Containers[i].Init {
			main = &r.Containers[i]
		}
	}
	if main != nil {
		f.StartedAt = main.StartedAt
		if main.Terminated {
			main.endFacts(&f)
			named, ok := namedReason(main.Message, fullRefreshReasons, seedLoadMacroReasons, loadRefusedReasons)
			if ok && main.ExitCode != 0 && f.Reason == "" && f.WorkerStop != WorkerStopStopped {
				f.Reason, f.Message = named, main.Message
			}
		}
	}
	for _, c := range r.Containers {
		if c.Init && c.Terminated && c.ExitCode != 0 && f.FailedContainer == "" {
			f.FailedContainer = c.Name
			if main == nil || !main.Terminated {
				c.endFacts(&f)
				named, ok := namedReason(c.Message, compiledCodeReasons)
				if ok && f.Reason == "" && f.WorkerStop != WorkerStopStopped {
					f.Reason, f.Message = named, c.Message
				}
			}
		}
	}
	if f.FailedContainer == "" && main != nil && main.Terminated && main.ExitCode != 0 {
		f.FailedContainer = main.Name
	}
	r.fileFacts(&f)
	// Of a container killed at its memory limit Kubernetes says only OOMKilled;
	// the worker names the Job, the limit and the setting that raises it.
	explained := (f.Reason != "" && decidedEnding(r.Ending)) || (f.Reason == "" && KilledForMemory(classifiedEndings[r.Ending]))
	if f.Message == "" || (explained && r.PlatformText != "") {
		f.Message = r.PlatformText
	}
	return f
}

// candidateMissing is the message of a validation whose node file is not
// stored where its release says.
const candidateMissing = "candidate_object_missing: the node's compiled SQL or validation spec is not stored where its release " +
	"says; a dbt node's compiled SQL is stored by its project's compile Job, so release the project again"

// fileFacts sets what the record's files say of the attempt. When the
// worker's stage-in step failed, the message names each required input it did
// not stage and why (every input but the parse cache, ParseCacheInput, the one
// optional input a recipe names; a validation's node file that is not stored
// gives candidateMissing). When no container failed but an output was not
// stored, the attempt fails at the worker's stage-out step, the message naming
// each such output and why: the Job's work did not reach execution-controller.
func (r ExitRecord) fileFacts(f *AttemptFacts) {
	var why []string
	switch f.FailedContainer {
	case recipe.StageInContainer:
		for _, file := range r.Files {
			if file.Output || file.File == ParseCacheInput || file.State == pkgmodel.WorkerFileStateStaged {
				continue
			}
			switch {
			case file.File == CandidateInput && file.State == pkgmodel.WorkerFileStateAbsent:
				why = append(why, candidateMissing)
			case file.State == pkgmodel.WorkerFileStateAbsent:
				why = append(why, "the input "+file.File+" was not staged: no file is stored where execution-controller keeps it")
			default:
				why = append(why, "the input "+file.File+" was not staged: "+file.Detail)
			}
		}
	case "":
		for _, file := range r.Files {
			if file.Output && file.State != pkgmodel.WorkerFileStateStored {
				why = append(why, "the output "+file.File+" was not stored: "+file.Detail)
			}
		}
		if len(why) > 0 {
			f.FailedContainer = recipe.StageOutContainer
		}
	}
	if len(why) > 0 {
		f.Message = strings.Join(why, "; ")
	}
}

// decidedEnding reports whether the worker decided ending outright, in which
// case its own sentence, the record's platform text, says why the attempt
// ended: a container the worker never let start is shown terminated with
// Kubernetes' ContainerStatusUnknown once its Job is deleted, which says
// nothing of the cause.
func decidedEnding(ending pkgmodel.WorkerEnding) bool {
	_, decided := decidedEndings[ending]
	return decided
}

// stoppedByWorker reports whether the record says a stop ended the attempt:
// the worker stopped it (stopped), its run was stopped before its Run reached
// the worker (refused with run_fenced), or, when a stop was asked for, its Job
// is gone (vanished), the worker holds nothing of it (unknown_attempt) or the
// worker refused its Run for a refusal that stands for a failure reason of
// its own (refusalReasons: start_by_passed, clock_off, not_ready), which no rule of the
// recipe caused, so no pod of it can run.
func (r ExitRecord) stoppedByWorker(stopRequested bool) bool {
	switch r.Ending {
	case pkgmodel.WorkerEndingStopped:
		return true
	case pkgmodel.WorkerEndingRefused:
		_, ownReason := refusalReasons[r.Refusal]
		return r.Refusal == pkgmodel.WorkerRefusalRunFenced || (stopRequested && ownReason)
	case pkgmodel.WorkerEndingVanished, pkgmodel.WorkerEndingUnknownAttempt:
		return stopRequested
	}
	return false
}

// endFacts sets f's exit code, end, termination reason and message from c,
// the container whose end stands for the attempt's.
func (c ContainerEnd) endFacts(f *AttemptFacts) {
	exit := c.ExitCode
	f.ExitCode, f.FinishedAt = &exit, c.FinishedAt
	f.TerminationReason = c.Reason
	f.Message = c.endMessage()
}

// reasonError is the termination reason Kubernetes gives a container that
// exited non-zero when it knows nothing more of why.
const reasonError = "Error"

// endMessage is c's end in one line: its reason and its message, or, when all
// it says is that it failed (reasonError and no message), its exit code.
func (c ContainerEnd) endMessage() string {
	if c.Reason == reasonError && c.Message == "" && c.ExitCode != 0 {
		return fmt.Sprintf("exited with code %d", c.ExitCode)
	}
	return joinReason(c.Reason, c.Message)
}

// joinReason is a container's end in one line: its reason and its message,
// or the one of them it has.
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
