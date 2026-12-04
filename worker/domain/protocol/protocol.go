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

// Outgoing is one message from the worker: exactly one field is set.
type Outgoing struct {
	Hello     *Hello
	Heartbeat *Heartbeat
}

// Incoming is one message from execution-controller: exactly one field is
// set, or none for a message this worker does not know.
type Incoming struct {
	Welcome   *Welcome
	Heartbeat *Heartbeat
}

// Registered is the certificate a registration gave the worker, the tenant it
// names and when it stops being valid.
type Registered struct {
	Certificate []byte
	TenantID    string
	NotAfter    time.Time
}
