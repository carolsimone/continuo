package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/google/uuid"
)

// tableCheckStage is the value of releasecheck.NodeValidationResult.Stage
// under which a check records the table check leg's per-project results,
// each named by its project.
const tableCheckStage = "table_check"

// TableAnswer is whether production holds one table, as the login of the
// project that owns it sees it.
type TableAnswer struct {
	Schema  string
	Name    string
	Present bool
}

// ProjectTableCheck is one project's part of a table check result: its Job's
// outcome ("ok" or "failed"), its log, the attempt whose log the customer's
// bucket holds (AttemptID), how long it ran, the Job's own message
// when it failed, and its answer for each table it was asked about.
type ProjectTableCheck struct {
	Project     string
	Status      string
	DBTLogURI   string
	AttemptID   string
	DurationMS  int64
	ErrorDetail string
	Tables      []TableAnswer
}

// HandleTableCheckResultInput carries the aggregated table check result from
// execution-controller (table.check.completed:v1).
type HandleTableCheckResultInput struct {
	ReleaseID string
	Status    string // "ok" | "failed"
	Projects  []ProjectTableCheck
	// ErrorDetail is the leg's own message: the worker's sentence when it
	// refused a Job's recipe or a Job was killed at its memory limit.
	ErrorDetail string
	// RecipeRefused says the worker refused the recipe of a table check Job
	// before it ran, by a rule of its own settings; ErrorDetail then carries
	// the worker's sentence.
	RecipeRefused bool
	// JobOutOfMemory says a table check Job was killed at its memory limit;
	// ErrorDetail then carries the worker's sentence.
	JobOutOfMemory bool
}

// tableCheckRequest is the body of table.check.requested:v1: the releasing
// project and whether the check is a fix's, and per project the tables its
// own login is asked about.
type tableCheckRequest struct {
	ReleaseID string                  `json:"release_id"`
	Project   string                  `json:"project"`
	Fix       bool                    `json:"fix"`
	Projects  []tableCheckProjectWire `json:"projects"`
}

type tableCheckProjectWire struct {
	ProjectName string                `json:"project_name"`
	Tables      []tableCheckTableWire `json:"tables"`
}

type tableCheckTableWire struct {
	UniqueID   string `json:"unique_id"`
	SchemaName string `json:"schema_name"`
	TableName  string `json:"table_name"`
}

// requestTableCheck moves a parsed check into checking_tables and asks
// execution-controller, on table.check.requested:v1, which of tables
// production holds: one Job per project, with that project's own login,
// since a login sees only the tables it may use.
func requestTableCheck(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check,
	ref release.TopologyRef, tables []release.ProjectTables, now time.Time) error {
	releaseID := r.ID()
	if err := r.TransitionToCheckingTables(ref, now); err != nil {
		return fmt.Errorf("transition to checking tables: %w", err)
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}
	body := tableCheckRequest{ReleaseID: releaseID, Project: r.ChangedProject(), Fix: r.Fix() != nil}
	for _, p := range tables {
		wire := tableCheckProjectWire{ProjectName: p.Project}
		for _, n := range p.Nodes {
			wire.Tables = append(wire.Tables, tableCheckTableWire{UniqueID: n.UniqueID, SchemaName: n.SchemaName, TableName: n.TableName})
		}
		body.Projects = append(body.Projects, wire)
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	if err := u.OutboxRepo().Create(ctx, &pkgoutbox.Entry{
		ID:            uuid.New(),
		AggregateType: "release-controller",
		AggregateID:   AggregateIDForRelease(releaseID),
		EventType:     "table_check_requested",
		Payload:       payload,
		StreamName:    streams.TableCheckRequestedV1,
		Status:        "pending",
	}); err != nil {
		return fmt.Errorf("outbox insert: %w", err)
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	d.Telemetry.ReleaseParseCompleted(ctx, releaseID, true, r.StageDuration(releasecheck.StatusParsing))
	return nil
}

// HandleTableCheckResult takes the table check's answer for a check in
// checking_tables. On success it keeps the tables production lacks on the
// check, fixes the plan with them (release.PlanValidation: each one a rebuilt
// node reads is built from its code, and the tables it reads join the plan by
// the same rule) and starts the candidate build. On failure it rejects the
// release production_tables_not_checked, or for the setting that stopped a Job
// (settingReason). A result for an unknown check, or for one no longer
// in checking_tables (a redelivery), changes nothing.
func HandleTableCheckResult(ctx context.Context, d *Deps, in HandleTableCheckResultInput) error {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck

	// Get, not Load: the table check leg has a single writer of this row, as
	// the parse and seed-build legs do.
	r, err := u.ReleaseCheckRepo().Get(ctx, in.ReleaseID)
	if err != nil {
		return fmt.Errorf("get release: %w", err)
	}
	if r == nil {
		d.Logger.Warn("table check result for unknown release; dropping", "release_id", in.ReleaseID)
		return nil
	}
	if r.Status() != releasecheck.StatusCheckingTables {
		d.Logger.Info("table check result for a check not checking tables; dropping",
			"release_id", in.ReleaseID, "status", r.Status())
		return nil
	}
	now := d.Clock.Now()
	r.RecordStageResults(tableCheckStage, tableCheckResults(in.Projects))
	if in.Status != release.NodeStatusOK {
		return rejectTableCheckFailed(ctx, d, u, r, in, failedTableChecks(in.Projects), now)
	}

	topo, err := candidateTopology(ctx, d, r)
	if err != nil {
		return err
	}
	prod, err := liveReleaseTopology(ctx, d, u)
	if err != nil {
		return err
	}
	scope, contextRebuilds, err := changedNodeIDsFor(ctx, u, d, r, topo, prod)
	if err != nil {
		return err
	}
	asked := release.TablesToCheck(topo, release.PlanValidation(topo, scope, contextRebuilds, nil))
	missing, unanswered := missingTables(asked, in.Projects)
	if len(unanswered) > 0 {
		// A Job that ended ok but answered nothing for a table it was asked
		// about leaves the plan unknown: the check fails closed.
		return rejectTableCheckFailed(ctx, d, u, r, in, unanswered, now)
	}
	r.RecordMissingProductionTables(missing)
	plan := release.PlanValidation(topo, scope, contextRebuilds, r.MissingProductionTables())

	// A node built from its code because production lacks it needs its own
	// upstreams in the candidate topology, as any rebuilt node does.
	if edges := release.UnbuildableCrossProjectUpstreams(topo, plan.RebuiltNodeIDs()); len(edges) > 0 {
		return rejectUnbuildableCrossProjectUpstream(ctx, d, u, r, in.ReleaseID, edges, now)
	}
	_, dependentsChecks := releaseNotices(d, r, topo, prod)
	return requestCandidateBuild(ctx, d, u, r, r.CandidateTopologyRef(), topo, plan,
		nodesTheFixChanged(r, scope), dependentsChecks, releasecheck.StatusCheckingTables, now)
}

// tableCheckResults records each project's table check Job as one result of
// the check's table_check stage, named by its project.
func tableCheckResults(projects []ProjectTableCheck) []releasecheck.NodeValidationResult {
	out := make([]releasecheck.NodeValidationResult, len(projects))
	for i, p := range projects {
		out[i] = releasecheck.NodeValidationResult{
			NodeID: p.Project, Status: p.Status, DBTLogURI: p.DBTLogURI, AttemptID: p.AttemptID, DurationMS: p.DurationMS,
			Detail: p.ErrorDetail,
		}
	}
	return out
}

// missingTables returns the nodes asked about whose table a project's answer
// says production lacks, and, per project, the tables asked about that its
// answer does not mention (a Job that printed no answer it could read).
func missingTables(asked []release.ProjectTables, answers []ProjectTableCheck) (missing []string, unanswered []release.FailedTableCheck) {
	present := make(map[string]map[string]bool, len(answers))
	for _, a := range answers {
		tables := make(map[string]bool, len(a.Tables))
		for _, t := range a.Tables {
			tables[t.Schema+"."+t.Name] = t.Present
		}
		present[a.Project] = tables
	}
	for _, p := range asked {
		var silent []string
		for _, n := range p.Nodes {
			table := n.SchemaName + "." + n.TableName
			held, answered := present[p.Project][table]
			switch {
			case !answered:
				silent = append(silent, table)
			case !held:
				missing = append(missing, n.UniqueID)
			}
		}
		if len(silent) > 0 {
			unanswered = append(unanswered, release.UnansweredTableCheck(p.Project, silent))
		}
	}
	return missing, unanswered
}

// failedTableChecks lists each project whose table check Job failed, with
// the Job's own message.
func failedTableChecks(projects []ProjectTableCheck) []release.FailedTableCheck {
	var failed []release.FailedTableCheck
	for _, p := range projects {
		if p.Status != release.NodeStatusOK {
			failed = append(failed, release.FailedTableCheck{Project: p.Project, Detail: p.ErrorDetail})
		}
	}
	return failed
}

// rejectTableCheckFailed rejects a check whose table check could not answer,
// failed naming each project that gave no answer and why: it cannot plan
// without the answer, and no change to the release's code fixes a warehouse
// that could not be asked.
func rejectTableCheckFailed(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, in HandleTableCheckResultInput,
	failed []release.FailedTableCheck, now time.Time) error {
	reason := pkg_model.RejectReasonProductionTablesNotChecked
	detail := release.SummarizeTableCheckFailure(failed)
	if setting, ok := settingReason(in.RecipeRefused, in.JobOutOfMemory); ok {
		reason, detail = setting, in.ErrorDetail
	}
	if err := r.Fail(string(reason), detail, nil, now); err != nil {
		return fmt.Errorf("transition to rejected: %w", err)
	}
	payload, err := d.Rejections.Encode(ports.ReleaseRejection{
		Shape:         ports.RejectionShapeTableCheck,
		ReleaseID:     r.ID(),
		Reason:        reason,
		ErrorDetail:   detail,
		Repo:          r.Repo(),
		CommitSHA:     r.CommitSHA(),
		CodeBundleURI: r.CodeBundleURI(),
	})
	if err != nil {
		return fmt.Errorf("encode rejection: %w", err)
	}
	if err := emitReleaseRejected(ctx, u, r, payload); err != nil {
		return err
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}
	if err := enqueueCheckFinished(ctx, u, r, now); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	d.Telemetry.ReleaseTableCheckCompleted(ctx, r.ID(), false, r.StageDuration(releasecheck.StatusCheckingTables))
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}
