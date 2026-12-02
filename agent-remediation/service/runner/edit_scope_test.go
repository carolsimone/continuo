package runner_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/serialization"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/agent-remediation/service/runner/step"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// requirementsFile is the dependency list of the contract node's project.
const requirementsFile = "services/svc-a/requirements.txt"

// outOfScopeFinding is what the runner finds in a draft that edits
// requirementsFile.
var outOfScopeFinding = remediation.Finding{
	Code:    "edit_out_of_scope",
	Message: requirementsFile + " is a dependency list, which a fix may not change; a fix that needs it is left to a person",
}

// editsRequirements is the contract fix with an edit of the project's
// requirements.txt beside it.
func editsRequirements(req prompt.ProposeRequest) ports.ProposeResult {
	r := contractAnswer(req)
	r.Files = append(r.Files, ports.ProposedFile{Path: requirementsFile, Content: "requests==2.32.3\nloader-helpers==9.9.9\n"})
	return r
}

// The contract type lists contract_packages as its one pre-flight check, as an
// install's type file may, and no check of the edit scope: the runner refuses
// the dependency list's edit all the same.
func TestRunner_AnEditOutsideTheEditScopeIsAFindingWhateverTheTypeLists(t *testing.T) {
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	h.llm.answer = editsRequirements
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, h.draftRows(id, 1, "preflight")[1].Findings)
	c := h.cluster(id, 1, 1)
	assert.Equal(t, remediation.ClusterHandedOver, c.Status, "the type's one draft is spent")
	want := fix.NodeOutcome{Status: fix.StatusFailed, Reason: outOfScopeFinding.Message, Code: model.HandoverReasonDraftsSpent}
	assert.Equal(t, &want, c.Outcome, "the person the node is handed over to reads which file and why")
	assert.Empty(t, h.checks.requests(), "no draft that edits a dependency list reaches a release check")
}

func TestRunner_ARevisionThatDropsTheOutOfScopeEditPasses(t *testing.T) {
	h := newHarness(t, withContractType(2, &refusingPackager{}))
	answersInTurn(h, editsRequirements, contractAnswer)
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	reqs := h.llm.all()
	require.Len(t, reqs, 2, "the refused draft goes back to the model once")
	assert.Contains(t, reqs[1].User, "- "+step.FindingLines([]remediation.Finding{outOfScopeFinding})[0]+"\n",
		"the revision is told which file it may not change")
	passes := h.draftRows(id, 1, "preflight")
	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, passes[1].Findings)
	assert.Empty(t, passes[2].Findings)
	draft := h.preflightDraft(id, 2)
	require.Len(t, draft.Edits, 1)
	assert.Equal(t, contractYAML, draft.Edits[0].Path)
	assert.Equal(t, remediation.ClusterChecked, h.cluster(id, 1, 1).Status)
	assert.Equal(t, fix.StatusVerifying, h.fixRow(1).Fix.Status, "the revised draft goes on to the gate")
}

// A path that keeps a placeholder the runner did not restore is named in the
// finding with the token written as words, as unknown_placeholder names it, so
// cleaning the finding for the next draft never numbers it again.
func TestRunner_TheEditScopeFindingNamesAPlaceholderInItsPathAsWords(t *testing.T) {
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult {
		r := contractAnswer(req)
		r.Files = append(r.Files, ports.ProposedFile{Path: "services/[redacted:secret:7]/requirements.txt", Content: "loader-helpers==9.9.9\n"})
		return r
	}
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, []remediation.Finding{{
		Code:    "edit_out_of_scope",
		Message: "services/redacted secret 7/requirements.txt is a dependency list, which a fix may not change; a fix that needs it is left to a person",
	}}, h.draftRows(id, 1, "preflight")[1].Findings, "the placeholder of a refused edit is no finding of its own: the edit goes whatever it holds")
}

// checkoutSeen stands in for contract_packages: it records the paths of the
// draft it judges and whether the pass's checkout holds requirementsFile, and
// finds nothing.
type checkoutSeen struct {
	orig      step.Check
	paths     *[]string
	holdsFile *bool
}

func (c checkoutSeen) Meta() step.Meta { return c.orig.Meta() }

func (c checkoutSeen) Check(ctx context.Context, in step.CheckInput) (step.CheckOutput, error) {
	files := make([]ports.ProposedFile, 0, len(in.Draft.Edits))
	for _, e := range in.Draft.Edits {
		*c.paths = append(*c.paths, e.Path)
		files = append(files, ports.ProposedFile{Path: e.Path, Content: e.Content})
	}
	root, _, err := in.Scratch.PatchedCheckout(ctx, files)
	if err != nil {
		return step.CheckOutput{}, err
	}
	_, statErr := os.Stat(filepath.Join(root, filepath.FromSlash(requirementsFile)))
	*c.holdsFile = statErr == nil
	return step.CheckOutput{Result: remediation.CheckResult{Check: string(c.orig.Meta().Name)}}, nil
}

// The type's checks judge only the edits inside the edit scope: a file outside
// it never reaches the checkout a check reads or a tool it runs, so the
// packager never reads a dependency list the runner refuses anyway.
func TestRunner_TheTypesChecksNeverSeeAnEditOutsideTheEditScope(t *testing.T) {
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	orig, _, ok := h.registry().Lookup("contract_packages")
	require.True(t, ok)
	var paths []string
	var holdsFile bool
	h.replaceStep(checkoutSeen{orig: orig.(step.Check), paths: &paths, holdsFile: &holdsFile})
	h.llm.answer = editsRequirements
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, []string{contractYAML}, paths, "the check judges the contract edit alone")
	assert.False(t, holdsFile, "the checkout never holds the refused file")
	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, h.draftRows(id, 1, "preflight")[1].Findings)
	draft := h.preflightDraft(id, 1)
	require.Len(t, draft.Edits, 2, "the pass row keeps the draft as the model wrote it")
	assert.Equal(t, requirementsFile, draft.Edits[1].Path)
}

// The pass's checkout never reads a file outside the edit scope, so a
// redaction marker in such an edit is no finding of its own: the edit is
// refused for its scope alone, and the revision is not told the file did not
// hold a marker it may well hold.
func TestRunner_AnEditOutsideTheEditScopeIsRefusedForItsScopeAlone(t *testing.T) {
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult {
		r := contractAnswer(req)
		r.Files = append(r.Files, ports.ProposedFile{Path: requirementsFile, Content: "requests==2.32.3\n# token [redacted:secret]\n"})
		return r
	}
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, h.draftRows(id, 1, "preflight")[1].Findings)
}

// The edit scope knows the install's projects from their repository paths: a
// properties file named after a model called profiles, under svc-a's models
// folder, is the project's own file, while profiles.yml at svc-a's root is its
// connection profile.
func TestRunner_TheEditScopeReadsTheProjectsRootsFromTheInstall(t *testing.T) {
	const properties = "services/svc-a/models/marts/profiles.yml"
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult {
		r := contractAnswer(req)
		r.Files = append(r.Files,
			ports.ProposedFile{Path: properties, Content: "version: 2\nmodels:\n  - name: profiles\n"},
			ports.ProposedFile{Path: "services/svc-a/profiles.yml", Content: "svc:\n  target: prod\n"},
		)
		return r
	}
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, []remediation.Finding{{
		Code:    "edit_out_of_scope",
		Message: "services/svc-a/profiles.yml is a connection profile, which a fix may not change; a fix that needs it is left to a person",
	}}, h.draftRows(id, 1, "preflight")[1].Findings)
}

// A draft whose every edit is outside the edit scope leaves the type's checks
// nothing to judge, so they do not run: the revision is told only which file it
// may not change, never that it returned no file.
func TestRunner_ADraftWithNoEditInsideTheScopeIsRefusedForItsScopeAlone(t *testing.T) {
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	typ := h.files.Types["python-validation"]
	typ.Preflight = refs("contract_paths_inside_folder", "contract_packages")
	h.files.Types[typ.Name] = typ
	h.runner = h.runnerOver(h.files)
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult {
		r := contractAnswer(req)
		r.Files = []ports.ProposedFile{{Path: requirementsFile, Content: "loader-helpers==9.9.9\n"}}
		return r
	}
	id := h.accept(trigger("validation", contractNode()))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, h.draftRows(id, 1, "preflight")[1].Findings)
	assert.Empty(t, h.draftRows(id, 1, "contract_paths_inside_folder"), "no check judges an empty draft")
	assert.Empty(t, h.draftRows(id, 1, "contract_packages"))
}

// plantOutOfScopeEdit adds an edit of requirementsFile to the draft that the
// done pre-flight row of try 1's cluster 1 stores, as a runner of a release
// before the edit scope would have left it.
func (h *harness) plantOutOfScopeEdit(id uuid.UUID) {
	h.t.Helper()
	pass, ok := h.draftRows(id, 1, "preflight")[1]
	require.True(h.t, ok)
	rec, err := serialization.DecodeRecord[serialization.PreflightRecord](pass.Output)
	require.NoError(h.t, err)
	planted := rec.Draft.Edits[0]
	planted.Path, planted.Original, planted.Content = requirementsFile, "requests==2.32.3\n", "requests==2.32.3\nloader-helpers==9.9.9\n"
	rec.Draft.Edits = append(slices.Clone(rec.Draft.Edits), planted)
	pass.Output, err = serialization.EncodeRecord(rec)
	require.NoError(h.t, err)
	h.saveStep(pass)
}

// A cluster checked before the edit scope was a rule, by a runner of the
// release before it, reaches the gate from its stored pre-flight row and never
// runs pre-flight again. The runner holds every checked draft to the scope once
// more before the cross-cluster checks and the gate: a draft outside it fails
// the try, as a cross-cluster check does, and no release check runs.
func TestRunner_ADraftCheckedBeforeTheRuleExistedNeverReachesTheGate(t *testing.T) {
	h := newHarness(t, withContractType(1, &refusingPackager{}))
	h.llm.answer = contractAnswer
	dctx := h.stopAfter(func(id uuid.UUID) bool {
		tries := h.store.Tries(id)
		return len(tries) == 1 && tries[0].Status == remediation.TryChecking
	})
	id := h.accept(trigger("validation", contractNode()))
	require.ErrorIs(t, h.runner.Drive(dctx, id), context.Canceled)
	require.Equal(t, remediation.ClusterChecked, h.cluster(id, 1, 1).Status)

	h.plantOutOfScopeEdit(id)

	h.reclaim(id)
	require.NoError(t, h.runner.Drive(ctx, id))

	for _, req := range h.checks.requests() {
		assert.NotEqual(t, 1, req.Try, "no release check runs try 1's draft outside the edit scope")
	}
	assert.Equal(t, remediation.TryFailed, h.try(id, 1).Status)
	row, ok := h.flowRows(id, 1)["edit_out_of_scope"]
	require.True(t, ok, "the refusal is recorded as a flow-level check row")
	require.Len(t, row, 1)
	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, row[0].Findings)
	failed := h.fixRow(1).Fix
	assert.Equal(t, fix.StatusFailed, failed.Status)
	assert.Equal(t, outOfScopeFinding.Message, failed.Rationale)
	assert.Equal(t, model.HandoverReasonUnverifiableEdits, failed.NodeOutcomes[contractNodeID].Code)
	assert.Equal(t, fix.StatusVerifying, h.fixRow(2).Fix.Status, "the next try's draft, held to the scope by its pre-flight, goes on to the gate")
}

// A try that waited for check approval under a runner of a release before the
// edit scope, and that a person lets run, is held to the scope before the gate
// too: no release check runs its draft outside it, and the try fails.
func TestRunner_RunTheCheckHoldsTheDraftsToTheEditScope(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()
	h.plantOutOfScopeEdit(id)

	h.answerCheck(1, fix.CheckAnswerRun, "alice")
	require.NoError(t, h.drive(id))

	for _, req := range h.checks.requests() {
		assert.NotEqual(t, 1, req.Try, "no release check runs try 1's draft outside the edit scope")
	}
	assert.Equal(t, remediation.TryFailed, h.try(id, 1).Status)
	row, ok := h.flowRows(id, 1)["edit_out_of_scope"]
	require.True(t, ok)
	require.Len(t, row, 1)
	assert.Equal(t, []remediation.Finding{outOfScopeFinding}, row[0].Findings)
}
