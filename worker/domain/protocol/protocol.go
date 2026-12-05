// Package protocol is the worker's model of the messages on its connection to
// execution-controller, free of the carrier that moves them. Each message
// holds its whole meaning in its own fields.
package protocol

import "time"

// Hello is the worker's first message on the control stream.
type Hello struct {
	WorkerID         string
	Version          string
	ProtocolVersions []uint32
	RecipeVersions   []uint32
	JobCapacity      uint32
	DoneUpTo         uint64
	Ready            bool
	FailedCheck      string
	// ClockOffset is the worker's clock minus execution-controller's database
	// clock, as the worker last measured it, on this connection or an earlier
	// one; ClockOffsetKnown is false until it has measured one.
	ClockOffset      time.Duration
	ClockOffsetKnown bool
}

// CheckResults is what the worker reports about itself after Welcome
// whenever it changes from what it last told the connection: its readiness,
// the first start-up check that failed, and its clock offset (its clock
// minus execution-controller's database clock).
type CheckResults struct {
	Ready            bool
	FailedCheck      string
	ClockOffset      time.Duration
	ClockOffsetKnown bool
}

// Heartbeat is sent by each side every heartbeat interval. From
// execution-controller, SentAt is the database's clock.
type Heartbeat struct {
	SentAt            time.Time
	RunningJobs       uint32
	KubernetesAnswers bool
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
// worker's lease and the "done up to" it saved, or a refusal.
type Welcome struct {
	Epoch    uint64
	DoneUpTo uint64
	Refusal  *Refusal
}

// Intent is one numbered piece of work execution-controller asks for, with
// the epoch of the worker's lease held by the execution-controller instance
// that sends it. This protocol version defines no kind of work yet.
type Intent struct {
	Number uint64
	Epoch  uint64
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
}

// Incoming is one message from execution-controller: exactly one field is
// set, or none for a message this worker does not know.
type Incoming struct {
	Welcome     *Welcome
	Intent      *Intent
	Heartbeat   *Heartbeat
	Certificate *Certificate
	Leave       *Leave
}

// Registered is the certificate a registration gave the worker, the tenant it
// names and when it stops being valid.
type Registered struct {
	Certificate []byte
	TenantID    string
	NotAfter    time.Time
}
