// Package telemetry is the worker's model of its telemetry port, where the
// telemetry process of an attempt's pod sends node telemetry: who may send
// (Claims, Sender), what a request tells (Request), and why the port refuses
// one (Refusal).
package telemetry

import "fmt"

// Reason is the word a refused request is counted under.
type Reason string

const (
	// ReasonNoToken is for a request without a pod token.
	ReasonNoToken Reason = "no_token"
	// ReasonBadToken is for a token that cannot be read, or whose signature
	// is not the one of its key.
	ReasonBadToken Reason = "bad_token"
	// ReasonUnknownKey is for a token signed with a key the cluster does not
	// publish.
	ReasonUnknownKey Reason = "unknown_key"
	// ReasonOtherIssuer is for a token that names another issuer than the
	// worker's cluster.
	ReasonOtherIssuer Reason = "other_issuer"
	// ReasonOtherAudience is for a token that was not made for continuo's
	// worker, such as one for the Kubernetes API.
	ReasonOtherAudience Reason = "other_audience"
	// ReasonExpired is for a token whose time has passed.
	ReasonExpired Reason = "expired"
	// ReasonNotYetValid is for a token whose time has not come: a clock is off.
	ReasonNotYetValid Reason = "not_yet_valid"
	// ReasonNoLivePod is for a token of a pod that is none of the worker's
	// Jobs', or that ended or is gone, and for one whose attempt the worker does
	// not follow, or whose exit record has its numbers already.
	ReasonNoLivePod Reason = "no_live_pod"
	// ReasonKeysUnreadable is for every request the worker cannot check,
	// because it cannot read the cluster's keys.
	ReasonKeysUnreadable Reason = "keys_unreadable"
	// ReasonTooLarge is for a body over the port's body limit.
	ReasonTooLarge Reason = "too_large"
	// ReasonNotTelemetry is for a request that is not one of the port's: another
	// path, method or content type, or a body that cannot be read.
	ReasonNotTelemetry Reason = "not_telemetry"
)

// Reasons are all of them.
func Reasons() []Reason {
	return []Reason{ReasonNoToken, ReasonBadToken, ReasonUnknownKey, ReasonOtherIssuer, ReasonOtherAudience, ReasonExpired,
		ReasonNotYetValid, ReasonNoLivePod, ReasonKeysUnreadable, ReasonTooLarge, ReasonNotTelemetry}
}

// Refusal is why the port refuses a request: the word it is counted under, and
// a sentence for a person.
type Refusal struct {
	Reason Reason
	Why    string
}

// Refuse returns the refusal for reason, whose sentence format and args give.
func Refuse(reason Reason, format string, args ...any) *Refusal {
	return &Refusal{Reason: reason, Why: fmt.Sprintf(format, args...)}
}
