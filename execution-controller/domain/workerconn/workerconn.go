// Package workerconn is execution-controller's model of a worker's
// connection: who the worker is, what it says in Hello, whether
// execution-controller takes it, and the worker's lease that records which
// execution-controller instance holds the connection.
package workerconn

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Identity names a worker: the tenant its certificate names and its id.
type Identity struct {
	TenantID string
	WorkerID string
}

var workerIDPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidWorkerID reports whether id is 1 to 63 lowercase letters, digits or
// '-', starting and ending with a letter or a digit: a name that fits a
// Kubernetes label and a certificate's common name alike.
func ValidWorkerID(id string) bool { return workerIDPattern.MatchString(id) }

// TenantWorker is the worker a tenant's work goes to: its id, and the protocol
// version spoken on its current or last connection, 0 when none is recorded.
type TenantWorker struct {
	ID       string
	Protocol uint32
}

// Hello is what a worker says first on its control stream.
type Hello struct {
	WorkerID         string
	Version          string
	ProtocolVersions []uint32
	RecipeVersions   []uint32
	JobCapacity      uint32
	DoneUpTo         uint64
	// CheckReport is the worker's readiness and the clock offset it measured
	// on an earlier connection (unknown on its first).
	CheckReport
	// MaxJobSizes is the maximum Job size of the worker's settings; nil when
	// the worker told none: it cannot read it, or does not know it.
	MaxJobSizes *model.MaxJobSizes
}

// Refusal is execution-controller's answer to a worker it does not take: a
// word of the worker_connection_refusal vocabulary, a sentence for a person
// and, for a version refusal, the version to upgrade to.
type Refusal struct {
	Reason    model.WorkerConnectionRefusal
	Message   string
	UpgradeTo string
}

// Judge decides whether execution-controller takes a worker's Hello.
type Judge struct {
	own       release
	ownRaw    string
	protocols []uint32
}

// NewJudge returns the Judge of an execution-controller of release version
// (empty, or anything that is no X.Y.Z release, for a build that is no
// release) that takes a worker speaking any of protocols.
func NewJudge(version string, protocols ...uint32) Judge {
	own, _ := parseRelease(version)
	return Judge{own: own, ownRaw: version, protocols: protocols}
}

// Protocol is the protocol version execution-controller speaks with a worker
// that said h: the newest both know, 0 when they share none.
func (j Judge) Protocol(h Hello) uint32 {
	var newest uint32
	for _, p := range h.ProtocolVersions {
		if p > newest && slices.Contains(j.protocols, p) {
			newest = p
		}
	}
	return newest
}

// Hello returns nil when execution-controller takes the worker id names,
// which said h, and otherwise the refusal. It takes a worker that names the
// worker of its certificate, speaks a protocol execution-controller takes and, when
// execution-controller runs a release, runs a release of the same minor
// version or of the one before it. "The one before" stays within one major version:
// a worker of another major version is refused.
func (j Judge) Hello(id Identity, h Hello) *Refusal {
	if h.WorkerID != id.WorkerID {
		return &Refusal{Reason: model.WorkerConnectionRefusalWorkerMismatch,
			Message: fmt.Sprintf("Hello names worker %q, but the connection's certificate names worker %q", h.WorkerID, id.WorkerID)}
	}
	upgradeTo := ""
	if j.own.set {
		upgradeTo = j.own.String()
	}
	if j.Protocol(h) == 0 {
		newer := len(h.ProtocolVersions) > 0 && slices.Min(h.ProtocolVersions) > slices.Max(j.protocols)
		return &Refusal{Reason: model.WorkerConnectionRefusalProtocolUnsupported, UpgradeTo: upgradeTo,
			Message: fmt.Sprintf("the worker speaks protocol %s, and execution-controller speaks protocol %s%s",
				joinVersions(h.ProtocolVersions), joinVersions(j.protocols), upgradeHint(upgradeTo, newer))}
	}
	if !j.own.set {
		return nil
	}
	theirs, ok := parseRelease(h.Version)
	if ok && theirs.major == j.own.major && (theirs.minor == j.own.minor || theirs.minor+1 == j.own.minor) {
		return nil
	}
	shown := h.Version
	if shown == "" {
		shown = "a build that is no release"
	}
	newer := ok && (theirs.major > j.own.major || (theirs.major == j.own.major && theirs.minor > j.own.minor))
	return &Refusal{Reason: model.WorkerConnectionRefusalVersionUnsupported, UpgradeTo: upgradeTo,
		Message: fmt.Sprintf("the worker runs %s, and execution-controller %s accepts a worker of its own minor version or the one before it%s",
			shown, upgradeTo, upgradeHint(upgradeTo, newer))}
}

// upgradeHint tells a person how to settle a refusal: a worker older than
// execution-controller is upgraded to version, and a worker newer than it
// waits for execution-controller's upgrade or runs version instead.
func upgradeHint(version string, workerNewer bool) string {
	if version == "" {
		return ""
	}
	if workerNewer {
		return "; the worker is newer than execution-controller: upgrade execution-controller, or run the worker at " + version
	}
	return "; upgrade the worker to " + version
}

func joinVersions(vs []uint32) string {
	if len(vs) == 0 {
		return "none"
	}
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = strconv.FormatUint(uint64(v), 10)
	}
	return strings.Join(parts, ", ")
}

// release is an X.Y.Z release version; set is false for a version that is no
// release.
type release struct {
	major, minor, patch int
	set                 bool
}

func (r release) String() string { return fmt.Sprintf("%d.%d.%d", r.major, r.minor, r.patch) }

// IsRelease reports whether version is an X.Y.Z release version, as
// parseRelease reads it.
func IsRelease(version string) bool {
	_, ok := parseRelease(version)
	return ok
}

// parseRelease reads "X.Y.Z" or "vX.Y.Z", with an optional "-pre-release" or
// "+build" suffix after the patch number.
func parseRelease(s string) (release, bool) {
	s = strings.TrimPrefix(s, "v")
	if i := strings.IndexAny(s, "-+"); i >= 0 {
		s = s[:i]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return release{}, false
	}
	var n [3]int
	for i, p := range parts {
		v, err := strconv.Atoi(p)
		if err != nil || v < 0 || p == "" {
			return release{}, false
		}
		n[i] = v
	}
	return release{major: n[0], minor: n[1], patch: n[2], set: true}, true
}

// Taking is what an execution-controller instance writes when a connection
// takes a worker's lease: the worker, the instance, the connection's source
// address, the protocol version the two sides speak, and the version, Job
// capacity, readiness and clock offset the worker reported in Hello.
type Taking struct {
	Identity
	Instance    string
	FromAddress string
	Version     string
	// Protocol is the protocol version spoken with the worker (Judge.Protocol).
	Protocol uint32
	// JobCapacity is the Job capacity the worker offers, 0 when it named none.
	JobCapacity uint32
	CheckReport
}

// Lease is a worker's lease as one connection holds it: the epoch the
// connection took and the "done up to" execution-controller had saved for the
// worker when it did.
type Lease struct {
	Identity
	Epoch    uint64
	DoneUpTo uint64
}

// ErrWorkerRemoved is the error, wrapped, of a write for a worker on the deny
// list (worker_removals): it takes no lease, and its certificate is not
// signed.
var ErrWorkerRemoved = errors.New("the worker was removed")

// RemovedRefusal is the refusal of the removed worker id names.
func RemovedRefusal(id Identity) *Refusal {
	return &Refusal{Reason: model.WorkerConnectionRefusalWorkerRemoved,
		Message: fmt.Sprintf("worker %s of tenant %s was removed", id.WorkerID, id.TenantID)}
}

// Loss is why a connection lost the worker's lease.
type Loss string

const (
	// LossTaken: a newer connection of the worker took its lease.
	LossTaken Loss = "taken"
	// LossRemoved: the worker was removed, so its lease is not renewed.
	LossRemoved Loss = "removed"
)

// LostLease is a lease an instance held that its renewal did not renew, and
// why.
type LostLease struct {
	Lease
	Loss Loss
}

// Holder is who holds a worker's lease now: the execution-controller
// instance (empty while none does), the source address of the connection
// that took it last and its epoch.
type Holder struct {
	Instance    string
	FromAddress string
	Epoch       uint64
}

// LeaseDuration is how long a worker's lease stays valid after its holder
// last renewed it, by the database's clock: as long as a side waits for a
// message before it closes the control stream, so a holder that misses two
// renewals keeps it.
const LeaseDuration = workerprotocol.SilenceLimit

// ConnectionMaxAge is the age at which an execution-controller instance asks
// a connection to leave: between 100 and 120 minutes, at the point random
// (in [0, 1)) picks, so connections taken together do not all end together.
// After a deploy or a new instance, connections spread over all instances
// again within about 2 hours.
func ConnectionMaxAge(random float64) time.Duration {
	const shortest, spread = 100 * time.Minute, 20 * time.Minute
	return shortest + time.Duration(random*float64(spread))
}

// LeaveReconnectAfter is the delay a Leave names: the worker connects again
// that long after it closed the connection.
const LeaveReconnectAfter = time.Second

// LeaveWindow is how long a shutting-down execution-controller instance
// spreads its Leaves over, when the shutdown deadline leaves time for it.
const LeaveWindow = 5 * time.Second

// LeaveGrace is how long an instance waits, after it sent Leave, for the
// worker to close the connection before it closes it itself.
const LeaveGrace = 5 * time.Second

// LeaveOffsets returns when, from the start of the window, each of n Leaves
// goes: evenly spread, the first at once and each later one window/n after
// the one before.
func LeaveOffsets(n int, window time.Duration) []time.Duration {
	offsets := make([]time.Duration, n)
	for i := range offsets {
		offsets[i] = window * time.Duration(i) / time.Duration(n)
	}
	return offsets
}

// TakeoverWatch is how long a connection that lost the worker's lease to a
// newer connection stays open, sending nothing, to watch for a takeover: a
// heartbeat interval and a third, so a live worker's next heartbeat arrives
// in it. The worker closes its old connection before it opens a new
// one, so an old connection that still sends a message in that time, and is
// still open when it ends, belongs to a second process holding the worker's
// key. A connection whose messages were only waiting to be read when the
// worker closed it ends in that time, and is no takeover.
const TakeoverWatch = workerprotocol.HeartbeatInterval + workerprotocol.HeartbeatInterval/3
