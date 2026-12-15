package ports

import "time"

// The result labels of RemediationMetrics.Try: how a cluster ended in the try
// that worked it.
const (
	// TryPassed: the try's release checks passed and the fix was handed
	// over for review.
	TryPassed = "passed"
	// TryGateFailed: a release check did not pass the fix, or never answered.
	TryGateFailed = "gate_failed"
	// TryChecksFailed: a cross-cluster check refused the try's drafts, or the
	// gate refused them at submit.
	TryChecksFailed = "checks_failed"
	// TryDraftsSpent: pre-flight refused every draft the cluster's type
	// allows.
	TryDraftsSpent = "drafts_spent"
	// TryDeclined: a step declined the cluster, or its draft made no edit.
	TryDeclined = "declined"
	// TryCheckRejected: a person rejected the check approval of the try's
	// drafts, so their release check never ran.
	TryCheckRejected = "check_rejected"
	// TryModelRefused: the model provider refused the request of the
	// cluster's prompt step (a Model refusal).
	TryModelRefused = "model_refused"
)

// The result labels of RemediationMetrics.Draft: how one pre-flight pass of a
// cluster ended.
const (
	// DraftPassed: no check of the pass found anything.
	DraftPassed = "passed"
	// DraftRevised: a check found something and the cluster has a draft left,
	// so the model revises the draft.
	DraftRevised = "revised"
	// DraftSpent: a check found something in the cluster's last draft.
	DraftSpent = "spent"
)

// The outcome labels of RemediationMetrics.Outcome: how a node ended when its
// remediation did.
const (
	// OutcomeFixed: a verified fix was handed over for review.
	OutcomeFixed = "fixed"
	// OutcomeHandedOver: the node was left to a human, with a reason.
	OutcomeHandedOver = "handed_over"
)

// The stage labels of RemediationMetrics.Stage: the kind of step a committed
// step was.
const (
	StageContext      = "context"
	StagePropose      = "propose"
	StagePreflight    = "preflight"
	StageCrossCluster = "cross_cluster"
	StageGate         = "gate"
	StageOutput       = "output"
)

// The direction labels of RemediationMetrics.Tokens.
const (
	TokensIn  = "in"
	TokensOut = "out"
)

// TypeNone is the type label of a node whose cluster no type matched.
const TypeNone = "none"

// RemediationMetrics counts what the remediation runner does, by the tenant
// the remediation records, the flow it follows and the type of the cluster it
// works. flow and typ are the names of loaded files, so their values are as
// many as the install has files. The steps
// of a cluster, the flow's own context steps among them, count under the
// cluster's type; typ is empty for the cross-cluster, gate and output stages,
// which belong to no cluster, and TypeNone for a node no type matched.
type RemediationMetrics interface {
	// Try counts one cluster ended by a try, with the Try* result.
	Try(tenant, flow, typ, result string)
	// Draft counts one pre-flight pass, with the Draft* result.
	Draft(tenant, flow, typ, result string)
	// Outcome counts one node of a remediation that ended, with the Outcome*
	// label and, for a node handed over, the reason the node carries.
	Outcome(tenant, flow, typ, outcome, reason string)
	// SystemFailure counts one remediation that stopped for a failure of the
	// runner, and waits to be redriven, by the kind of that failure.
	SystemFailure(tenant, flow, reason string)
	// Stage observes how long one committed step took.
	Stage(tenant, flow, typ, stage string, d time.Duration)
	// Tokens adds the n tokens one answered model call used, in the
	// direction TokensIn or TokensOut.
	Tokens(tenant, flow, typ, direction string, n int)
	// Answer counts one model call the model answered, not one the response
	// cache replayed, by the model that answered, how its answer ended (a
	// Stop* reason) and its refusal category (RefusalNone for every answer
	// that is no Model refusal, and for a refusal that names none).
	Answer(tenant, flow, typ, model, stopReason, category string)
}

// NopRemediationMetrics counts nothing.
type NopRemediationMetrics struct{}

var _ RemediationMetrics = NopRemediationMetrics{}

func (NopRemediationMetrics) Try(string, string, string, string)                    {}
func (NopRemediationMetrics) Draft(string, string, string, string)                  {}
func (NopRemediationMetrics) Outcome(string, string, string, string, string)        {}
func (NopRemediationMetrics) SystemFailure(string, string, string)                  {}
func (NopRemediationMetrics) Stage(string, string, string, string, time.Duration)   {}
func (NopRemediationMetrics) Tokens(string, string, string, string, int)            {}
func (NopRemediationMetrics) Answer(string, string, string, string, string, string) {}
