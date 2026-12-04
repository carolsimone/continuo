// Package workerconn is execution-controller's model of a worker's
// connection: who the worker is, what it says in Hello, whether
// execution-controller takes it, and the worker's lease that records which
// execution-controller instance holds the connection.
package workerconn

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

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

// Hello is what a worker says first on its control stream.
type Hello struct {
	WorkerID         string
	Version          string
	ProtocolVersions []uint32
	RecipeVersions   []uint32
	JobCapacity      uint32
	DoneUpTo         uint64
	Ready            bool
	FailedCheck      string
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
	own      release
	ownRaw   string
	protocol uint32
}

// NewJudge returns the Judge of an execution-controller of release version
// (empty, or anything that is no X.Y.Z release, for a build that is no
// release) that speaks protocol.
func NewJudge(version string, protocol uint32) Judge {
	own, _ := parseRelease(version)
	return Judge{own: own, ownRaw: version, protocol: protocol}
}

// Hello returns nil when execution-controller takes the worker id names,
// which said h, and otherwise the refusal. It takes a worker that names the
// worker of its certificate, speaks execution-controller's protocol and, when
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
	if !slices.Contains(h.ProtocolVersions, j.protocol) {
		newer := len(h.ProtocolVersions) > 0 && slices.Min(h.ProtocolVersions) > j.protocol
		return &Refusal{Reason: model.WorkerConnectionRefusalProtocolUnsupported, UpgradeTo: upgradeTo,
			Message: fmt.Sprintf("the worker speaks protocol %s, and execution-controller speaks protocol %d%s",
				joinVersions(h.ProtocolVersions), j.protocol, upgradeHint(upgradeTo, newer))}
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
// address and the readiness the worker reported in Hello.
type Taking struct {
	Identity
	Instance    string
	FromAddress string
	Ready       bool
	FailedCheck string
}

// Lease is a worker's lease as one connection holds it: the epoch the
// connection took and the "done up to" execution-controller had saved for the
// worker when it did.
type Lease struct {
	Identity
	Epoch    uint64
	DoneUpTo uint64
}

// LeaseDuration is how long a worker's lease stays valid after its holder
// last renewed it, by the database's clock: as long as a side waits for a
// message before it closes the control stream, so a holder that misses two
// renewals keeps it.
const LeaseDuration = workerprotocol.SilenceLimit
