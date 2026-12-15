// Package step defines the contract between the runner and the steps it runs.
// A step is a small unit of work at one stage of a remediation: it gathers
// evidence, builds a model request, checks a draft, checks every cluster's
// draft together, judges a try at the gate, works out who must
// approve the result, or hands the result over. Each step describes itself
// with a Meta, and the runner reaches it only through the interface of its
// Kind. This package imports no adapter.
package step

import (
	"context"
	"errors"
	"time"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/flow"
	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
)

// Kind says which interface a step implements.
type Kind string

const (
	// KindContext is a ContextSource.
	KindContext Kind = "context"
	// KindPrompt is a Prompt.
	KindPrompt Kind = "prompt"
	// KindCheck is a Check, a CrossCheck or a LongCheck.
	KindCheck Kind = "check"
	// KindApprover is an Approver.
	KindApprover Kind = "approver"
	// KindOutput is a PassOutput or a GiveUpOutput.
	KindOutput Kind = "output"
)

// Meta is how a step describes itself.
type Meta struct {
	Name        flow.StepName
	Kind        Kind
	Description string
	// Needs lists the evidence keys the step reads.
	Needs []remediation.EvidenceKey
	// Provides lists the evidence keys the step writes.
	Provides []remediation.EvidenceKey
	// Stages lists the stages the step may be placed at.
	Stages []flow.Stage
	// MayStandAsGateRun reports whether the step may stand in the flow's gate
	// as the check that runs the release check.
	MayStandAsGateRun bool
}

// ContextSource gathers evidence for one cluster.
type ContextSource interface {
	Meta() Meta
	Gather(ctx context.Context, in ContextInput) (ContextOutput, error)
}

// ContextInput is what a context step reads: the failure and the evidence
// gathered so far.
type ContextInput struct {
	Failure  remediation.Failure
	Evidence remediation.Evidence
}

// ContextOutput is what a context step returns: the evidence it gathered, or a
// decision to decline the cluster. A step declines by setting Declined; Decline
// is the optional reason text, and may be empty.
type ContextOutput struct {
	Evidence map[remediation.EvidenceKey]any
	Declined bool
	Decline  string
}

// ErrModelRefused is the error a Model returns for a Model refusal: the model
// provider declined to answer the request, for its own safety reasons. A
// prompt step stops at it. The runner reads the refusal from the Model it gave
// the step, whatever the step returns, and hands the cluster over with
// model_refused.
var ErrModelRefused = errors.New("the model provider refused the request")

// Model is the handle the runner gives a prompt step for its model call. It
// returns ErrModelRefused for a Model refusal.
type Model interface {
	Propose(ctx context.Context, req prompt.ProposeRequest) (ports.ProposeResult, error)
}

// Prompt builds the model's request for one cluster, calls the model through
// the Model it is given and reads the answer into a draft.
type Prompt interface {
	Meta() Meta
	Propose(ctx context.Context, in PromptInput, m Model) (PromptOutput, error)
}

// PromptInput is what a prompt step reads. Revision is the revision's number,
// 0 for the first draft. The rest is set on a revision, a draft after the
// first: Previous is the draft before it, PreviousRequest and PreviousAnswer are the
// last model call of that draft, and Findings is what the checks found in the
// draft. A step revises through RevisionRequest.
type PromptInput struct {
	Failure         remediation.Failure
	Evidence        remediation.Evidence
	Revision        int
	Previous        *remediation.Draft
	PreviousRequest *prompt.ProposeRequest
	PreviousAnswer  *ports.ProposeResult
	Findings        []remediation.Finding
}

// PromptOutput is the draft a prompt step read from the model's answer, or a
// decision to decline the cluster. A step declines by setting Declined; Decline
// is the optional reason text, and may be empty.
type PromptOutput struct {
	Draft    remediation.Draft
	Declined bool
	Decline  string
}

// Check checks one cluster's draft before it is verified.
type Check interface {
	Meta() Meta
	Check(ctx context.Context, in CheckInput) (CheckOutput, error)
}

// CheckInput is what a check reads. Scratch is the draft applied to a checkout
// for this pass.
type CheckInput struct {
	Failure  remediation.Failure
	Evidence remediation.Evidence
	Draft    remediation.Draft
	Scratch  *Scratch
}

// CheckOutput is a check's result and any evidence it gathered.
type CheckOutput struct {
	Result   remediation.CheckResult
	Evidence map[remediation.EvidenceKey]any
}

// CrossCheck checks the drafts of every cluster of a try together.
type CrossCheck interface {
	Meta() Meta
	CheckAll(ctx context.Context, in CrossInput) (remediation.CheckResult, error)
}

// CrossInput is what a cross-cluster check reads.
type CrossInput struct {
	Trigger remediation.Trigger
	Drafts  []ClusterDraft
}

// ClusterDraft is one cluster with the draft it produced and the evidence it
// was made from.
type ClusterDraft struct {
	Cluster  remediation.Cluster
	Draft    remediation.Draft
	Evidence remediation.Evidence
}

// LongCheck is a check that starts work and answers later, such as the gate
// that submits release checks and polls them. Submit starts the work and
// returns a verdict whose result is waiting and whose ReleaseChecks are the
// checks it started, so the runner can record them with the fix. A Submit
// that refuses the try returns a verdict whose result is not waiting and holds
// the findings, with no check started. Poll reads the answer of a waiting result.
type LongCheck interface {
	Meta() Meta
	Submit(ctx context.Context, in GateInput) (GateVerdict, error)
	Poll(ctx context.Context, in GateInput, waiting remediation.CheckResult) (GateVerdict, error)
}

// GateInput is what a gate reads: the try's checked drafts and the fix
// they belong to. SubmittedAt is the StartedAt of the gate step's row, which
// the runner takes before Submit runs, so it is no later than the submit; it is
// zero for the Submit itself. A poll counts how long checks have been unreadable
// from it, so a poll refuses an input without it.
type GateInput struct {
	Remediation remediation.Remediation
	Try         remediation.Try
	Trigger     remediation.Trigger
	Drafts      []ClusterDraft
	FixID       string
	SubmittedAt time.Time
}

// GateVerdict is the answer of a submit or a poll. ReleaseChecks are the
// release checks that judged the drafts, as far as this call read them: a submit
// lists every check it started as queued, and a poll lists the checks whose
// status it read, so a check it could not read keeps the values already
// recorded. VerifyError is why the checks could not be judged, and Phases are
// the checks seen queued or running in this call, for the fix row.
type GateVerdict struct {
	Result        remediation.CheckResult
	ReleaseChecks []fix.ReleaseCheck
	VerifyError   string
	Phases        []fix.ReleaseCheck
}

// Approver works out who must approve what a remediation did with each of its
// nodes. The runner runs it inside the transaction that ends the remediation,
// before the outputs, which it hands the approvers to. An error fails that
// transaction, so the end runs again; node_owner returns none, so an owner it
// cannot read never stops an end.
type Approver interface {
	Meta() Meta
	Approvers(ctx context.Context, in ApproverInput) ([]fix.Approver, error)
}

// ApproverInput is what an approver reads: the trigger, the nodes to name an
// approver for and the clusters they were worked in, each with the evidence
// its steps gathered (and its draft, for a cluster the fix covers).
type ApproverInput struct {
	Trigger  remediation.Trigger
	Clusters []ClusterDraft
	Nodes    []string
}

// PassOutput hands a verified fix over, inside the unit of work that
// commits the pass.
type PassOutput interface {
	Meta() Meta
	Pass(ctx context.Context, u uow.UnitOfWork, in OutputInput, v remediation.Verified) error
}

// GiveUpOutput hands over the nodes a remediation leaves to a human, inside
// the unit of work that commits the remediation's end.
type GiveUpOutput interface {
	Meta() Meta
	GiveUp(ctx context.Context, u uow.UnitOfWork, in OutputInput) error
}

// OutputInput is what an output step reads. HandedOver is set for the give-up
// output: every node the remediation leaves to a human, sorted by node id.
// Approvers is who must approve each node the output acts on, sorted by node
// id: the nodes the verified fix covers for the pass output, and the nodes
// handed over for the give-up output.
type OutputInput struct {
	Remediation remediation.Remediation
	Try         remediation.Try
	Trigger     remediation.Trigger
	Snapshot    remediation.Snapshot
	HandedOver  []remediation.HandOver
	Approvers   []fix.Approver
}
