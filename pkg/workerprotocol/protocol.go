// Package workerprotocol holds the numbers execution-controller and the worker
// agree on for the worker connection (pkg/proto/worker/v1): the protocol and
// recipe versions, the heartbeat rhythm and the gRPC limits both ends set.
package workerprotocol

import (
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// ProtocolVersion is the version of the worker protocol this build speaks.
// This version carries the Run, Stop, StopRun and Claim intents, Progress,
// Exit, ExitStored, Deliver, Fetch and the worker's snapshot, which ends with
// SnapshotDone: execution-controller sends a worker no intent before it has
// handled that message; an exit record carries, on each init container's
// end, the result block that container printed, and what became of each file
// the recipe names; a recipe's containers carry their secret roles, and its
// Job the project those roles are mapped for; a recipe names the files the
// worker stages in and out; and the
// attempt's log the worker delivers, with the record's last lines, is the
// recipe's main container's or, when it never started, the log of the init
// container whose failure kept it from starting; and a Claim describes the Job
// an execution-controller of an earlier version created for the attempt
// itself, which the worker adopts when it holds no Job of its own for the
// attempt; and each container with a secret role runs under mask, which the
// recipe's mask-setup step copies into the pod, with the Secret of each of its
// roles mounted read-only where mask reads it; and the worker writes every
// full log into the customer's bucket, names it on the exit record
// (customer_log), hands execution-controller only a failed attempt's log, and
// sends a log from the bucket when execution-controller asks (ReadLog); and
// the worker reports the last result of each of its checks (CheckResults'
// results), a check its settings switch off marked as off (CheckResult's off),
// and runs them again when execution-controller asks (RunChecks); and every
// Progress of an attempt the worker follows, and its Exit once more, carries
// what the worker saw of the attempt in Kubernetes (AttemptTelemetry: when its
// Job was created and when its pod had a machine, the names of the pod and the
// machine, and the memory limit of its main container, which a worker of an
// earlier build leaves out), its moments in continuo's server time, which the
// worker works out with a clock offset that leaves the network's delay out: each
// heartbeat of execution-controller answers the worker's last Hello or Heartbeat
// with the times that takes, the first of them in Welcome; and the main container of
// each Job of kind task runs mask's telemetry process, which sends to the
// worker's telemetry port: the moments it tells (when the main container and
// the node's code started, and when the runtime exited) go with the ones the
// worker saw, and an exit record carries what the attempt's node telemetry adds
// up to (NodeTelemetry), and leaves out when the node's code started when that
// does not say how the runtime's time splits up; and the worker sends the live
// numbers of each attempt whose pod runs on a Numbers call (LiveNumbers); and
// the Run of a task's attempt names the attempt, its release and the two
// moments only run-controller stamps, for its node telemetry (TaskAttempt). It
// refuses a worker that speaks only version 1 (which acts on no intent),
// version 2 (which sends no snapshot), version 3 (which does not act on
// StopRun, so a cancelled run's Jobs would keep running), version 4 (which
// drops the result block of a seed's dependents check, so the check's
// findings and reason would be lost), version 5 (which drops a recipe's
// secret keys, so a python-csv node would run without the keys to read its
// CSV), version 6 (which drops a recipe's files, so a Job would run
// without its inputs and its outputs would never be stored), version 7
// (which delivers no log of an attempt whose init container failed, so a
// release check's compile that failed in dbt would reach release-controller
// and remediation without dbt's error) or version 8 (which stamps no output
// and checks no input's stamp, so a file changed in storage would reach a
// container that holds the warehouse login), version 9 (which adopts no
// Job an execution-controller of an earlier version created, so such an
// attempt would end attempt_lost while its pod still runs), version 10
// (which reads Secrets by name in a recipe, so a recipe that names secret
// roles would run its containers with no login), version 11 (which sends no
// live output, so a running attempt's page would show none) or version 12
// (which knows no mask-setup step and mounts no Secret where mask reads it, so
// it would refuse every recipe that runs under mask, or run mask with no
// secret to mask) or version 13 (which hands over every attempt's log and
// none of the bucket's, so continuo would keep succeeded logs and could show
// none from the customer's bucket) or version 14 (which reports only its
// first failed check and runs no check when asked, so the worker page would
// show none of its checks and its button would do nothing) or version 15
// (which marks no check as off and runs no network policy check, so a
// worker would take work with nothing proving that its cluster limits Job
// pods, and the worker page could not show a check its settings switch off)
// or version 16 (which sends no moment of an attempt and no name of its pod
// or machine, so no attempt report would carry them, and reads no heartbeat
// in Welcome, so it would judge a Run's start-by time before it knows how far
// its clock is off) or version 17 (which starts no telemetry process in a Job
// and keeps nothing of what one sends, so no attempt report would say what
// happened inside the attempt's pod) or version 18 (which sends no live
// numbers, so a running attempt's page would show none) or version 19 (which
// reads no TaskAttempt from a Run, so an attempt's node telemetry could name
// neither its release nor when its task was ready and when it was dispatched).
// It takes a worker of version 20 (AcceptedVersions), which refuses a recipe
// with the empty SQL step (EmptyRunVersion): execution-controller gives such a
// worker the release check's Job without that step.
// It accepts a worker that does not know a recipe's machine timeout: such a
// worker counts the start timeout and the deadline from the Job's creation. It
// also accepts one that does not know a recipe's size group: such a worker
// gives the Job no CPU or memory size. And it accepts one that tells no memory
// limit of an attempt (AttemptTelemetry's memory_limit_bytes): the attempt's
// memory peak is then shown alone. And it accepts one that does not know how
// many attempts of a task were killed for their memory (RecipeJob's
// memory_kills): such a worker gives the next attempt no more memory.
// A change to the messages or the service of pkg/proto/worker/v1 fails
// TestTheWorkerContractChangesOnlyWithItsProtocolVersion until this version
// is raised and the new contract's digest recorded for it, and an edit of
// worker.proto whose Go code was not generated again (pkg/generate_proto.sh)
// fails TestTheWorkerContractsGoCodeIsGeneratedFromItsSource.
const ProtocolVersion uint32 = 21

// EmptyRunVersion is the first version whose worker runs the Job that builds a
// node's empty table with the team's own dbt: the empty SQL step of its recipe
// (recipe.EmptySQLContainer) writes, with no secret role, a file a container
// with one reads, which a worker of an earlier version refuses.
const EmptyRunVersion uint32 = 21

// AcceptedVersions are the versions of the worker protocol
// execution-controller takes a worker of, the oldest first. A version before
// ProtocolVersion is here when execution-controller knows what its worker
// lacks and gives it only work it can do.
func AcceptedVersions() []uint32 { return []uint32{20, ProtocolVersion} }

// RecipeVersion is the version of the recipe format this build writes or
// follows.
const RecipeVersion = recipe.Version

// HeartbeatInterval is how often each side sends a Heartbeat on the control
// stream once Welcome has been sent; execution-controller sends one more at
// once for each of the worker's.
const HeartbeatInterval = 15 * time.Second

// MissedHeartbeats is how many heartbeat intervals without any message from
// the other side make a side close the control stream.
const MissedHeartbeats = 3

// SilenceLimit is how long a side waits for any message before it closes the
// control stream.
const SilenceLimit = MissedHeartbeats * HeartbeatInterval

// MaxMessageBytes bounds every message either side receives or sends on the
// connection.
const MaxMessageBytes = 4 << 20

// KeepaliveTime is how long a side lets the HTTP/2 connection sit idle before
// it pings, and KeepaliveTimeout how long it waits for the answer before it
// closes the connection. The heartbeat is the protocol's own liveness check;
// the ping finds a dead TCP connection under it.
const (
	KeepaliveTime    = 30 * time.Second
	KeepaliveTimeout = 10 * time.Second
)

// KeepaliveMinTime is the shortest ping interval execution-controller allows a
// worker; a worker pings no more often than KeepaliveTime.
const KeepaliveMinTime = 20 * time.Second

// PodStopGrace is the termination grace period of every Job pod the worker
// creates: how long Kubernetes lets a pod's containers stop once the Job is
// deleted or ran past its deadline. execution-controller counts on it when it
// settles an attempt asked to stop whose worker stays offline.
const PodStopGrace = 30 * time.Second

// ReconnectMaxWait is the longest a worker waits before it connects to
// execution-controller again, however many connections in a row failed.
// execution-controller counts on it when it tells an instance that stopped
// from a worker that stays away.
const ReconnectMaxWait = 60 * time.Second

// ClockOffsetLimit is how far the worker's clock may be off continuo's
// database clock, which every heartbeat of execution-controller carries:
// while it is off by more, the worker is not ready and refuses every Run with
// clock_off, since it cannot judge a start-by time.
const ClockOffsetLimit = 10 * time.Second

// UnansweredRunMargin is how long after a Run's start-by time
// execution-controller waits for the worker's answer before it fails the
// attempt (worker_offline or control_plane_unavailable). It covers a Run that
// reaches the worker just before its start-by time and a worker clock up to
// ClockOffsetLimit off, so the worker never starts a Job execution-controller
// has already given up on, and leaves the rest for the answer to arrive.
const UnansweredRunMargin = 30 * time.Second

// ExitVersion is the version of the exit record format the worker writes.
const ExitVersion uint32 = 1

// FileKindLog is the kind of file Deliver hands over for continuo's copy of
// a failed attempt's log, FileKindOutput the kind it hands over for an output
// the attempt's recipe names, and FileKindReadLog the kind it answers a
// ReadLog with: the full log from the customer's bucket, which
// execution-controller passes on and never stores.
const (
	FileKindLog     = "log"
	FileKindOutput  = "output"
	FileKindReadLog = "read_log"
)

// MaxFileBytes is the largest log Deliver takes; a larger one is refused.
const MaxFileBytes = 128 << 20

// MaxOutputBytes is the largest output Deliver takes; a larger one is
// refused. execution-controller writes an output to the store as it arrives,
// never holding it whole.
const MaxOutputBytes = 1 << 30

// FileChunkBytes is how many bytes of a file one FileChunk carries at most.
const FileChunkBytes = 1 << 20

// OutputChunkBytes is how many bytes of a container's output one OutputChunk
// carries at most. The worker sends what it read as soon as it read it, so a
// quiet container's line goes alone and a loud container's output goes in
// chunks of this size.
const OutputChunkBytes = 16 << 10

// NumbersBytes is how many bytes one LiveNumbers message takes at most, more than
// three times what one with a full query list does; execution-controller refuses
// a larger one.
const NumbersBytes = 64 << 10

// StampChunkBytes is how many bytes of stamps, the members' names and their
// stamps together, one FileChunk carries at most. An output's stamps cross in
// the chunks before its first byte, which carry no data, the first of them
// naming the file, so execution-controller holds every stamp before it
// stores any member.
const StampChunkBytes = 1 << 20

// MaxStampBytes bounds the stamps of one output, the members' names and their
// stamps together, room for some 150,000 members: execution-controller
// refuses a delivery whose stamps are larger, which bounds the memory it
// holds them in, since each stamp takes StampChars of them.
const MaxStampBytes = 16 << 20

// StampChars is how many characters a stamp has: HMAC-SHA256 in lowercase
// hex.
const StampChars = 64

// IsStamp reports whether s has a stamp's shape: StampChars lowercase hex
// digits. Only the worker can tell whether a stamp matches a file.
func IsStamp(s string) bool {
	return len(s) == StampChars && strings.Trim(s, "0123456789abcdef") == ""
}

// StampBytes is what the stamp of member counts toward StampChunkBytes and
// MaxStampBytes: the member's name and the stamp.
func StampBytes(member, stamp string) int { return len(member) + len(stamp) }

// ExitTailLines is how many of the main container's last lines an exit
// record carries, after every long run of rows in the log was cut
// (pkg/rowdump).
const ExitTailLines = 50
