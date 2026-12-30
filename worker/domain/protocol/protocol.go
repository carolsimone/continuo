// Package protocol is the worker's model of the messages on its connection to
// execution-controller, free of the carrier that moves them. Each message
// holds its whole meaning in its own fields.
package protocol

import (
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
)

// Hello is the worker's first message on the control stream.
type Hello struct {
	WorkerID         string
	Version          string
	ProtocolVersions []uint32
	RecipeVersions   []uint32
	JobCapacity      uint32
	DoneUpTo         uint64
	// CheckResults is the worker's readiness and its clock offset, measured on
	// this connection or an earlier one.
	CheckResults
	// MaxJobSizes is the maximum Job size the worker's settings hold, nil while
	// the worker cannot tell it.
	MaxJobSizes *pkgmodel.MaxJobSizes
	// SentAt is when the message left the worker, on the worker's clock.
	SentAt time.Time
}

// CheckResults is what the worker reports about itself, in Hello and after
// Welcome whenever it changes from what it last told the connection: its
// readiness, the first check that keeps it from taking work (a worker_check
// word, empty while it is ready), its clock offset (its clock minus
// execution-controller's database clock; ClockOffsetKnown is false until it
// has measured one), and the last result of each check, in vocabulary order.
type CheckResults struct {
	Ready            bool
	FailedCheck      string
	ClockOffset      time.Duration
	ClockOffsetKnown bool
	Results          []checks.Result
}

// Heartbeat is sent by each side every heartbeat interval, and by
// execution-controller once more, at once, for each of the worker's.
// execution-controller's first one comes in Welcome. SentAt is when it left its
// sender, on the worker's clock from the worker and on the database's clock from
// execution-controller.
type Heartbeat struct {
	SentAt            time.Time
	RunningJobs       uint32
	KubernetesAnswers bool
	// WorkerSentAt and ReceivedAt are execution-controller's answer to the
	// worker's last Hello or Heartbeat: that message's SentAt, and when it
	// reached execution-controller, on the database's clock. They are zero
	// in the worker's own heartbeats.
	WorkerSentAt time.Time
	ReceivedAt   time.Time
}

// Refusal is execution-controller's refusal of a registration or a control
// stream: a word of the worker_connection_refusal vocabulary, a sentence for
// a person and, for a version refusal, the version to upgrade to.
type Refusal struct {
	Reason    string
	Message   string
	UpgradeTo string
}

// Welcome is execution-controller's answer to Hello: the epoch of the
// worker's lease, the "done up to" it saved and its first heartbeat, or a
// refusal.
type Welcome struct {
	Epoch     uint64
	DoneUpTo  uint64
	Heartbeat Heartbeat
	Refusal   *Refusal
}

// Intent is one numbered piece of work execution-controller asks for, with
// the epoch of the worker's lease held by the execution-controller instance
// that sends it. Exactly one of Run, Stop, StopRun and Claim is set; an
// intent with none of them asks for nothing this worker knows.
type Intent struct {
	Number  uint64
	Epoch   uint64
	Run     *Run
	Stop    *Stop
	StopRun *StopRun
	Claim   *Claim
}

// Run asks the worker to run attempt Attempt with Recipe, creating its Job no
// later than StartBy. TaskAttempt names the attempt of a task the Job runs, nil
// when it runs none: a release check's, a schema Job's or a dependents drop's.
type Run struct {
	Attempt     string
	StartBy     time.Time
	Recipe      recipe.Recipe
	TaskAttempt *TaskAttempt
}

// TaskAttempt names one attempt of a task as the tenant knows it, for the
// attempt's node telemetry: its node, by project, schema and table, the schedule
// of its run, its run and task, its number among the attempts of the task (from
// 0) and the release the run runs on. TaskReadyAt and DispatchedAt are the two
// moments only run-controller stamps, on its own clock: when the task
// was ready to be dispatched, the zero time on an attempt with no continuo lease wait,
// and when the attempt was dispatched. A dispatch that told no release or moment
// leaves it empty.
type TaskAttempt struct {
	Tenant       string
	Project      string
	Schema       string
	Table        string
	Schedule     string
	Run          string
	Task         string
	Number       int32
	Release      string
	TaskReadyAt  time.Time
	DispatchedAt time.Time
}

// Stop asks the worker to end attempt Attempt: to delete its Job with its
// pods and answer with its exit record.
type Stop struct {
	Attempt string
}

// StopRun asks the worker to end every attempt of run Run, the attempts
// Attempts names and every Job labelled with the run, and to refuse any later
// Run of it.
type StopRun struct {
	Run      string
	Attempts []string
}

// Claim asks the worker to tell what it holds of attempt Attempt, and to
// start nothing. When the worker holds no Job of its own for the attempt, it
// adopts the Job Adoptable describes, which an execution-controller of an
// earlier version created itself, and follows it to its end.
type Claim struct {
	Attempt   string
	Adoptable AdoptableJob
}

// AdoptableJob describes a Job the worker did not create, which it adopts for
// an attempt it claims: a Job of this Name that carries no worker label and
// every one of these Labels. A zero AdoptableJob describes none.
type AdoptableJob struct {
	Name   string
	Labels map[string]string
}

// Progress is all the worker knows of an attempt it follows. AcceptedIntent is
// the Run it acted on, or the Claim it adopted the attempt's Job for (zero in
// the snapshot's progress of an attempt that has no Job), Running the attempt's
// main container once that started, and Telemetry the attempt's moments, in
// continuo's server time (clock.Reading.ServerTime), where its pod runs and how
// much memory it may use. Of an attempt whose exit record the worker sealed it
// names the intent alone: the Exit after it tells the rest. DoneUpTo is the
// worker's "done up to". Snapshot is true for the progress of an attempt in the
// worker's snapshot: the worker holds the attempt's Job, or its sealed exit
// record.
type Progress struct {
	Attempt        string
	AcceptedIntent uint64
	Running        *ContainerRunning
	DoneUpTo       uint64
	Snapshot       bool
	Telemetry      attempt.Telemetry
}

// Exit hands over the exit record of an attempt, which the worker sends until
// execution-controller answers that it stored it (ExitStored). The moments of its
// Telemetry are in continuo's server time by the clock offset the record was sealed
// with, or by the offset of now when none was known then, while the record's Digest
// is of the moments the worker sealed, on its own clock. They repeat what each
// Progress told, so one that was lost takes nothing with it. Only the start of the
// node's code is left out, when NodeTelemetry has no split.
type Exit struct {
	attempt.Record
}

// SnapshotDone ends the worker's snapshot, the list of every attempt it holds
// that it sends after Welcome on each connection.
type SnapshotDone struct{}

// ContainerRunning is a container that started running, Since that time;
// Main is true for the pod's main container.
type ContainerRunning struct {
	Container string
	Main      bool
	Since     time.Time
}

// ExitStored tells the worker that execution-controller stored the exit
// record of Attempt whose digest is Digest.
type ExitStored struct {
	Attempt string
	Digest  string
}

// Leave asks the worker to close the control stream and connect again after
// ReconnectAfter, for Reason, a word of the worker_leave_reason vocabulary.
type Leave struct {
	ReconnectAfter time.Duration
	Reason         string
}

// Renew asks execution-controller for a new certificate on the control
// stream: CertificateRequest is a PEM-encoded certificate request signed by
// the worker's key.
type Renew struct {
	CertificateRequest []byte
}

// Certificate answers Renew: the new certificate, or a refusal.
type Certificate struct {
	Issued  *Registered
	Refusal *Refusal
}

// Outgoing is one message from the worker: exactly one field is set.
type Outgoing struct {
	Hello     *Hello
	Heartbeat *Heartbeat
	Renew     *Renew
	Checks    *CheckResults
	// MaxJobSizes is the maximum Job size, sent after Welcome whenever it
	// changes from what the worker last told the connection.
	MaxJobSizes  *pkgmodel.MaxJobSizes
	Progress     *Progress
	SnapshotDone *SnapshotDone
	Exit         *Exit
}

// Incoming is one message from execution-controller: exactly one field is
// set, or none for a message this worker does not know.
type Incoming struct {
	Welcome     *Welcome
	Intent      *Intent
	ExitStored  *ExitStored
	Heartbeat   *Heartbeat
	Certificate *Certificate
	Leave       *Leave
	ReadLog     *ReadLog
	// RunChecks is set when execution-controller asks the worker to run
	// every check again now (a person asked on the worker page).
	RunChecks bool
}

// ReadLog asks the worker for the full log of one attempt, which lies in the
// customer's bucket at Location, the address the attempt's exit record named
// (attempt.Record.CustomerLog). The worker answers on Deliver, naming
// Request; nothing of the log is stored.
type ReadLog struct {
	Request  string
	Attempt  string
	Location string
}

// Registered is the certificate a registration gave the worker, the tenant it
// names and when it stops being valid.
type Registered struct {
	Certificate []byte
	TenantID    string
	NotAfter    time.Time
}

// OutputEnd says how a container whose output the worker sent live ended:
// its exit code, Kubernetes's reason (Completed, Error, OOMKilled…) and when,
// the zero time when Kubernetes gives no end time.
type OutputEnd struct {
	ExitCode   int32
	Reason     string
	FinishedAt time.Time
}
