package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/google/uuid"
	"github.com/lib/pq"
)

// deploymentsRepository is the Postgres adapter implementing
// repository.DeploymentRepository over the deployments table.
type deploymentsRepository struct {
	exec   outbox.Executor
	logger *slog.Logger
}

var _ repository.DeploymentRepository = (*deploymentsRepository)(nil)

// NewDeploymentsRepository constructs a repository.DeploymentRepository over
// deployments. Pass *sqlx.DB for autocommit or *sqlx.Tx for
// transactional use; outbox.Executor abstracts both.
func NewDeploymentsRepository(exec outbox.Executor, logger *slog.Logger) repository.DeploymentRepository {
	return &deploymentsRepository{exec: exec, logger: logger}
}

// deploymentRow is the adapter-internal scan struct. The Deployment aggregate
// itself carries no persistence tags; mapping happens here.
type deploymentRow struct {
	ID                  uuid.UUID  `db:"id"`
	MessageProcessingID *uuid.UUID `db:"message_processing_id"`
	TaskID              uuid.UUID  `db:"task_id"`
	RunID               uuid.UUID  `db:"run_id"`
	TenantID            string     `db:"tenant_id"`
	JobParams           []byte     `db:"job_params"`
	Status              string     `db:"status"`
	RetryCount          int        `db:"retry_count"`
	MaxRetries          int        `db:"max_retries"`
	NextAttemptAt       time.Time  `db:"next_attempt_at"`
	CreatedAt           time.Time  `db:"created_at"`
	DeployedAt          *time.Time `db:"deployed_at"`
	ErrorMessage        *string    `db:"error_message"`
	Mode                string     `db:"mode"`
	ReleaseID           *string    `db:"release_id"`
	NodeID              *string    `db:"node_id"`
	Outcome             *string    `db:"outcome"`
	DBTLogURI           *string    `db:"dbt_log_uri"`
	RunResultsURI       *string    `db:"run_results_uri"`
	FailedContainer     *string    `db:"failed_container"`
	OutcomeAt           *time.Time `db:"outcome_at"`
	Facts               []byte     `db:"facts"`
	LastReport          []byte     `db:"last_report"`
	WorkerID            *string    `db:"worker_id"`
	StartBy             *time.Time `db:"start_by"`
	ExitEnding          *string    `db:"exit_ending"`
	ExitDigest          *string    `db:"exit_digest"`
}

func (r *deploymentsRepository) Add(ctx context.Context, d *model.Deployment) error {
	var (
		jobParams         []byte
		taskID, runID     uuid.UUID
		releaseID, nodeID *string
		err               error
	)
	switch {
	case d.Mode().IsWorkerJob():
		job := d.WorkerJob()
		if jobParams, err = json.Marshal(serialization.WorkerJobFromDomain(job)); err != nil {
			return fmt.Errorf("marshal worker job command: %w", err)
		}
		// task_id/run_id are NOT NULL; a schema Job or a dependents drop has no
		// task, so both name the try itself.
		taskID, runID = d.ID(), d.ID()
		if d.Mode() == model.ModeDependentsDrop {
			nid := job.Relation()
			nodeID = &nid
		} else {
			rid, schema := job.ReleaseID, job.CandidateSchema
			releaseID, nodeID = &rid, &schema
		}
	case d.Mode().IsLeg():
		vcmd := d.ValidationCommand()
		if jobParams, err = json.Marshal(serialization.ValidationDeployTaskFromDomain(vcmd)); err != nil {
			return fmt.Errorf("marshal validation deploy command: %w", err)
		}
		// task_id/run_id are NOT NULL but validation rows have no real
		// task/schedule identity; derive stable synthetic UUIDs from (release_id,
		// node_id) so re-adds map to the same row.
		taskID, runID = model.ValidationSyntheticIDs(vcmd.ReleaseID, vcmd.NodeID)
		rid, nid := vcmd.ReleaseID, vcmd.NodeID
		releaseID, nodeID = &rid, &nid
	default:
		cmd := d.Command()
		if jobParams, err = json.Marshal(serialization.DeployTaskFromDomain(cmd)); err != nil {
			return fmt.Errorf("marshal deploy command: %w", err)
		}
		if taskID, runID, err = commandIDs(cmd); err != nil {
			return err
		}
	}

	const query = `
		INSERT INTO deployments (
			id, message_processing_id, task_id, run_id, job_params,
			status, retry_count, max_retries, next_attempt_at, created_at,
			mode, release_id, node_id, tenant_id
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`
	if _, err := r.exec.ExecContext(ctx, query,
		d.ID(), d.MessageProcessingID(), taskID, runID, jobParams,
		string(d.Status()), d.RetryCount(), d.MaxRetries(), d.NextAttemptAt(), d.CreatedAt(),
		string(d.Mode()), releaseID, nodeID, d.TenantID(),
	); err != nil {
		return fmt.Errorf("insert deployments row: %w", err)
	}
	return nil
}

func (r *deploymentsRepository) Save(ctx context.Context, d *model.Deployment) error {
	facts, err := encodeFacts(d.Facts())
	if err != nil {
		return fmt.Errorf("save deployment %s: %w", d.ID(), err)
	}
	report, err := encodeReport(d)
	if err != nil {
		return fmt.Errorf("save deployment %s: %w", d.ID(), err)
	}
	const query = `
		UPDATE deployments
		SET status = $2, retry_count = $3, next_attempt_at = $4, deployed_at = $5, error_message = $6,
		    outcome = $7, dbt_log_uri = $8, outcome_at = $9, run_results_uri = $10, failed_container = $11,
		    facts = $12, last_report = $13,
		    worker_id = $14, start_by = $15, exit_ending = $16, exit_digest = $17,
		    state_changed_at = CASE WHEN status <> $2 THEN NOW() ELSE state_changed_at END
		WHERE id = $1`
	res, err := r.exec.ExecContext(ctx, query,
		d.ID(), string(d.Status()), d.RetryCount(), d.NextAttemptAt(), d.DeployedAt(), d.ErrorMessage(),
		nullableStr(d.Outcome()), nullableStr(d.DBTLogURI()), d.OutcomeAt(), nullableStr(d.DBTRunResultsURI()),
		nullableStr(d.FailedContainer()), facts, report,
		nullableStr(d.WorkerID()), d.StartBy(), nullableStr(string(d.ExitEnding())), nullableStr(d.ExitDigest()),
	)
	if err != nil {
		return fmt.Errorf("save deployment %s: %w", d.ID(), err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("deployment %s not found for save", d.ID())
	}
	return nil
}

// validationSelectColumns is the column list reconstituted into a Deployment by
// the validation getters. Mirrors the order deploymentRow's db tags expect.
const validationSelectColumns = `
	id, message_processing_id, task_id, run_id, tenant_id, job_params,
	status, retry_count, max_retries, next_attempt_at,
	created_at, deployed_at, error_message,
	mode, release_id, node_id, outcome, dbt_log_uri, outcome_at, run_results_uri, failed_container, facts, last_report,
	worker_id, start_by, exit_ending, exit_digest`

func (r *deploymentsRepository) GetByReleaseNode(ctx context.Context, check model.ReleaseCheckKey, nodeID string, mode model.Mode) (*model.Deployment, error) {
	const query = `
		SELECT` + validationSelectColumns + `
		FROM deployments
		WHERE mode = $3 AND tenant_id = $4 AND release_id = $1 AND node_id = $2`
	var row deploymentRow
	if err := r.exec.QueryRowContext(ctx, query, check.ReleaseID, nodeID, string(mode), check.TenantID).Scan(
		&row.ID, &row.MessageProcessingID, &row.TaskID, &row.RunID, &row.TenantID, &row.JobParams,
		&row.Status, &row.RetryCount, &row.MaxRetries, &row.NextAttemptAt,
		&row.CreatedAt, &row.DeployedAt, &row.ErrorMessage,
		&row.Mode, &row.ReleaseID, &row.NodeID, &row.Outcome, &row.DBTLogURI, &row.OutcomeAt, &row.RunResultsURI,
		&row.FailedContainer, &row.Facts, &row.LastReport,
		&row.WorkerID, &row.StartBy, &row.ExitEnding, &row.ExitDigest,
	); err != nil {
		if err == sql.ErrNoRows {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("get validation deployment for release check %s node %s: %w", check, nodeID, err)
	}
	return r.toAggregate(&row), nil
}

func (r *deploymentsRepository) PendingValidationCount(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) (int, error) {
	const query = `
		SELECT COUNT(*)
		FROM deployments
		WHERE mode = $2 AND tenant_id = $3 AND release_id = $1 AND outcome IS NULL`
	var n int
	if err := r.exec.QueryRowContext(ctx, query, check.ReleaseID, string(mode), check.TenantID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count pending validations for release check %s: %w", check, err)
	}
	return n, nil
}

func (r *deploymentsRepository) ListValidationResults(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) ([]*model.Deployment, error) {
	const query = `
		SELECT` + validationSelectColumns + `
		FROM deployments
		WHERE mode = $2 AND tenant_id = $3 AND release_id = $1 AND outcome IS NOT NULL
		ORDER BY outcome_at ASC`
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, query, check.ReleaseID, string(mode), check.TenantID); err != nil && err != sql.ErrNoRows {
		return nil, fmt.Errorf("list validation results for release check %s: %w", check, err)
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = r.toAggregate(row)
	}
	return out, nil
}

func (r *deploymentsRepository) ListValidationByRelease(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) ([]*model.Deployment, error) {
	const query = `
		SELECT` + validationSelectColumns + `
		FROM deployments
		WHERE mode = $2 AND tenant_id = $3 AND release_id = $1
		ORDER BY created_at ASC`
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, query, check.ReleaseID, string(mode), check.TenantID); err != nil && err != sql.ErrNoRows {
		return nil, fmt.Errorf("list validation deployments for release check %s: %w", check, err)
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = r.toAggregate(row)
	}
	return out, nil
}

// toAggregate reconstitutes a Deployment from a row. If job_params cannot be
// deserialized (data corruption — it is written from a valid command) the
// task/schedule identity is recovered from the dedicated columns so the
// dispatcher can still fail the deployment and report the failure under that
// identity; the aggregate's IsDeployable() will report false.
func (r *deploymentsRepository) toAggregate(row *deploymentRow) *model.Deployment {
	facts := r.decodeFacts(row)
	var reconstitute func(
		uuid.UUID, *uuid.UUID, command.ValidationDeployTask, model.Status, int, int, time.Time, time.Time,
		*time.Time, *string, string, string, string, string, *time.Time, model.AttemptFacts,
	) *model.Deployment
	switch model.Mode(row.Mode) {
	case model.ModeValidation:
		reconstitute = model.ReconstituteValidation
	case model.ModeSeedBuild:
		reconstitute = model.ReconstituteSeedBuild
	case model.ModeCompile:
		reconstitute = model.ReconstituteCompile
	case model.ModeTableCheck:
		reconstitute = model.ReconstituteTableCheck
	}
	if model.Mode(row.Mode).IsWorkerJob() {
		return r.workerJobAggregate(row, facts)
	}
	if reconstitute != nil {
		d := reconstitute(
			row.ID, row.MessageProcessingID, r.legCommand(row), model.Status(row.Status),
			row.RetryCount, row.MaxRetries, row.NextAttemptAt, row.CreatedAt,
			row.DeployedAt, row.ErrorMessage,
			derefStr(row.Outcome), derefStr(row.DBTLogURI), derefStr(row.RunResultsURI), derefStr(row.FailedContainer), row.OutcomeAt,
			facts,
		)
		if row.WorkerID != nil {
			d.HydrateWorker(*row.WorkerID, row.StartBy, pkgmodel.WorkerEnding(derefStr(row.ExitEnding)), derefStr(row.ExitDigest))
		}
		return d
	}

	var cmd command.DeployTask
	var cmdDTO serialization.DeployTaskDTO
	if err := json.Unmarshal(row.JobParams, &cmdDTO); err != nil {
		r.logger.Error("deployment job_params unparseable — recovering identity from columns",
			"deployment_id", row.ID, "error", err)
		cmd = command.DeployTask{TaskID: row.TaskID.String(), RunID: row.RunID.String()}
	} else {
		cmd = cmdDTO.ToDomain()
	}
	cmd.TenantID = row.TenantID
	d := model.ReconstituteProduction(
		row.ID, row.MessageProcessingID, cmd, model.Status(row.Status),
		row.RetryCount, row.MaxRetries, row.NextAttemptAt, row.CreatedAt,
		row.DeployedAt, row.ErrorMessage,
		derefStr(row.Outcome), row.OutcomeAt, facts,
	)
	d.HydrateLastReport(r.decodeReport(row))
	if row.WorkerID != nil {
		d.HydrateWorker(*row.WorkerID, row.StartBy, pkgmodel.WorkerEnding(derefStr(row.ExitEnding)), derefStr(row.ExitDigest))
	}
	return d
}

// workerJobAggregate rebuilds a schema Job's or a dependents drop's try with the
// worker that runs it. If job_params cannot be deserialized (data corruption,
// it is written from a valid command) the try keeps only its tenant.
func (r *deploymentsRepository) workerJobAggregate(row *deploymentRow, facts model.AttemptFacts) *model.Deployment {
	var dto serialization.WorkerJobDTO
	if err := json.Unmarshal(row.JobParams, &dto); err != nil {
		r.logger.Error("worker job deployment job_params unparseable — keeping only its tenant",
			"deployment_id", row.ID, "mode", row.Mode, "error", err)
	}
	d := model.ReconstituteWorkerJob(row.ID, model.Mode(row.Mode), dto.ToDomain(row.TenantID), model.Status(row.Status),
		row.NextAttemptAt, row.CreatedAt, row.DeployedAt, row.ErrorMessage, derefStr(row.Outcome), row.OutcomeAt, facts)
	if row.WorkerID != nil {
		d.HydrateWorker(*row.WorkerID, row.StartBy, pkgmodel.WorkerEnding(derefStr(row.ExitEnding)), derefStr(row.ExitDigest))
	}
	return d
}

// legCommand reads the command of a release check leg's row (validation, seed
// build or compile) with the tenant of its tenant_id column. If job_params
// cannot be deserialized (data corruption — it is written from a valid
// command) the release and node are recovered from their columns.
func (r *deploymentsRepository) legCommand(row *deploymentRow) command.ValidationDeployTask {
	var vcmd command.ValidationDeployTask
	var vcmdDTO serialization.ValidationDeployTaskDTO
	if err := json.Unmarshal(row.JobParams, &vcmdDTO); err != nil {
		r.logger.Error("release check leg deployment job_params unparseable — recovering identity from columns",
			"deployment_id", row.ID, "mode", row.Mode, "error", err)
		vcmd = command.ValidationDeployTask{
			ReleaseID: derefStr(row.ReleaseID),
			NodeID:    derefStr(row.NodeID),
		}
	} else {
		vcmd = vcmdDTO.ToDomain()
	}
	vcmd.TenantID = row.TenantID
	return vcmd
}

// decodeReport reads a production row's last_report. A row that reported
// nothing yet has none; a column that does not decode (data corruption: it is
// written from a valid report) is logged and read as none, so the attempt is
// reported afresh.
func (r *deploymentsRepository) decodeReport(row *deploymentRow) *model.Report {
	if len(row.LastReport) == 0 {
		return nil
	}
	var p pkgevents.TaskStatusReport
	if err := json.Unmarshal(row.LastReport, &p); err != nil {
		r.logger.Error("deployment last_report unparseable — reading it as none", "deployment_id", row.ID, "error", err)
		return nil
	}
	rep := serialization.ReportToDomain(p)
	return &rep
}

// encodeReport renders d's last report for the last_report column: the
// task.status.updated:v1 payload it was emitted as, NULL before any.
func encodeReport(d *model.Deployment) (any, error) {
	rep := d.LastReport()
	if rep == nil {
		return nil, nil
	}
	b, err := json.Marshal(serialization.ReportFromDomain(d.Command(), *rep))
	if err != nil {
		return nil, fmt.Errorf("encode last report: %w", err)
	}
	return b, nil
}

// decodeFacts reads a row's facts column. A row never observed has none; a
// column that does not decode (data corruption: it is written from valid
// facts) is logged and read as no facts, so the attempt is observed afresh.
func (r *deploymentsRepository) decodeFacts(row *deploymentRow) model.AttemptFacts {
	if len(row.Facts) == 0 {
		return model.AttemptFacts{}
	}
	var dto serialization.AttemptFactsDTO
	if err := json.Unmarshal(row.Facts, &dto); err != nil {
		r.logger.Error("deployment facts unparseable — reading them as none", "deployment_id", row.ID, "error", err)
		return model.AttemptFacts{}
	}
	return dto.ToDomain()
}

// encodeFacts renders facts for the facts column: NULL while nothing is known.
func encodeFacts(f model.AttemptFacts) (any, error) {
	b, err := json.Marshal(serialization.AttemptFactsFromDomain(f))
	if err != nil {
		return nil, fmt.Errorf("encode facts: %w", err)
	}
	if string(b) == "{}" {
		return nil, nil
	}
	return b, nil
}

// nullableStr maps an empty string to NULL so columns guarded by an
// IN (...) OR IS NULL check accept the "not yet set" state.
func nullableStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// derefStr returns the pointed-to string, or "" when the pointer is nil.
func derefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// commandIDs parses the command's task/schedule identity into the UUID column
// values. The command holds them as strings (its wire form); the table stores
// them as typed UUID columns for indexing and identity recovery.
func commandIDs(cmd command.DeployTask) (uuid.UUID, uuid.UUID, error) {
	taskID, err := uuid.Parse(cmd.TaskID)
	if err != nil {
		return uuid.Nil, uuid.Nil, fmt.Errorf("parse task_id %q: %w", cmd.TaskID, err)
	}
	runID, err := uuid.Parse(cmd.RunID)
	if err != nil {
		return uuid.Nil, uuid.Nil, fmt.Errorf("parse run_id %q: %w", cmd.RunID, err)
	}
	return taskID, runID, nil
}

// AddAttempt inserts a production deployment unless its task already has a
// deployment of the same attempt (uq_deployments_task_attempt), and reports
// whether it did.
func (r *deploymentsRepository) AddAttempt(ctx context.Context, d *model.Deployment) (bool, error) {
	if d.Mode() != model.ModeProduction {
		return false, fmt.Errorf("AddAttempt called on %s deployment %s", d.Mode(), d.ID())
	}
	jobParams, err := json.Marshal(serialization.DeployTaskFromDomain(d.Command()))
	if err != nil {
		return false, fmt.Errorf("marshal deploy command: %w", err)
	}
	taskID, runID, err := commandIDs(d.Command())
	if err != nil {
		return false, err
	}
	report, err := encodeReport(d)
	if err != nil {
		return false, err
	}
	facts, err := encodeFacts(d.Facts())
	if err != nil {
		return false, err
	}
	res, err := r.exec.ExecContext(ctx, `
		INSERT INTO deployments (
			id, message_processing_id, task_id, run_id, job_params,
			status, retry_count, max_retries, next_attempt_at, created_at,
			mode, deployed_at, error_message, outcome, outcome_at, facts, last_report, tenant_id, worker_id, start_by
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
		ON CONFLICT (task_id, attempt) WHERE mode = 'production' AND attempt IS NOT NULL DO NOTHING`,
		d.ID(), d.MessageProcessingID(), taskID, runID, jobParams,
		string(d.Status()), d.RetryCount(), d.MaxRetries(), d.NextAttemptAt(), d.CreatedAt(),
		string(d.Mode()), d.DeployedAt(), d.ErrorMessage(), nullableStr(d.Outcome()), d.OutcomeAt(), facts, report, d.TenantID(),
		nullableStr(d.WorkerID()), d.StartBy())
	if err != nil {
		return false, fmt.Errorf("insert attempt %d of task %s: %w", d.Command().Attempt, taskID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// LoadByTaskAttempt locks the production deployment of the task's attempt;
// found is false when the task has none.
func (r *deploymentsRepository) LoadByTaskAttempt(ctx context.Context, taskID string, attempt int) (*model.Deployment, bool, error) {
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments
		WHERE task_id = $1 AND mode = $2 AND attempt = $3
		FOR UPDATE`, taskID, string(model.ModeProduction), attempt); err != nil {
		return nil, false, fmt.Errorf("load attempt %d of task %s: %w", attempt, taskID, err)
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return r.toAggregate(rows[0]), true, nil
}

// HasAttemptAfter reports whether the task has a production deployment of a
// later attempt.
func (r *deploymentsRepository) HasAttemptAfter(ctx context.Context, taskID string, attempt int) (bool, error) {
	var found []bool
	if err := r.exec.SelectContext(ctx, &found, `SELECT true FROM deployments
		WHERE task_id = $1 AND mode = $2 AND attempt > $3
		LIMIT 1`, taskID, string(model.ModeProduction), attempt); err != nil {
		return false, fmt.Errorf("look up the attempts of task %s after %d: %w", taskID, attempt, err)
	}
	return len(found) > 0, nil
}

// LockSchemaDrop takes the transaction-scoped advisory lock of tenantID's
// schema, so two teardowns of one schema write their drops one after the
// other, then reports whether a schema_drop try of that schema is pending,
// reserved or in flight.
func (r *deploymentsRepository) LockSchemaDrop(ctx context.Context, tenantID, schema string) (bool, error) {
	if _, err := r.exec.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('schema_drop:' || $1 || '/' || $2, 0))`,
		tenantID, schema); err != nil {
		return false, fmt.Errorf("lock the drops of schema %s of tenant %s: %w", schema, tenantID, err)
	}
	var found []int
	if err := r.exec.SelectContext(ctx, &found, `SELECT 1 FROM deployments
		WHERE mode = $1 AND tenant_id = $4 AND node_id = $2 AND status = ANY($3)
		LIMIT 1`, string(model.ModeSchemaDrop), schema,
		pq.Array(append(model.StatusStrings(model.InFlightStatuses()), string(model.StatusPending))), tenantID); err != nil {
		return false, fmt.Errorf("look for a drop of schema %s of tenant %s under way: %w", schema, tenantID, err)
	}
	return len(found) > 0, nil
}

// CandidateSchemaOwner reads the releasing project of the newest row of the
// release check check that used a candidate schema (a schema Job's try, a
// validation or a seed-build row), and false when none remains. A schema Job's
// try names the project in job_params' project, a validation or seed-build row
// in its release_project. A row that names no releasing project takes the
// project of the release check's newest compile row, the project it released.
func (r *deploymentsRepository) CandidateSchemaOwner(ctx context.Context, check model.ReleaseCheckKey) (string, bool, error) {
	var owners []string
	if err := r.exec.SelectContext(ctx, &owners, `SELECT
			COALESCE(NULLIF(job_params->>'project', ''), job_params->>'release_project', '') AS project
		FROM deployments
		WHERE tenant_id = $3 AND release_id = $1 AND mode = ANY($2)
		ORDER BY created_at DESC
		LIMIT 1`, check.ReleaseID, pq.Array(model.ModeStrings([]model.Mode{model.ModeSchemaCreate, model.ModeValidation, model.ModeSeedBuild})),
		check.TenantID); err != nil {
		return "", false, fmt.Errorf("read the project of release check %s: %w", check, err)
	}
	if len(owners) == 0 {
		return "", false, nil
	}
	if owners[0] == "" {
		project, _, err := r.CompiledProject(ctx, check)
		if err != nil {
			return "", false, err
		}
		owners[0] = project
	}
	return owners[0], true, nil
}

// CompiledProject reads the project of the newest compile row of the release
// check check, the project it released, and false when it has none.
func (r *deploymentsRepository) CompiledProject(ctx context.Context, check model.ReleaseCheckKey) (string, bool, error) {
	var projects []string
	if err := r.exec.SelectContext(ctx, &projects, `SELECT COALESCE(job_params->>'project_name', '')
		FROM deployments
		WHERE tenant_id = $3 AND release_id = $1 AND mode = $2
		ORDER BY created_at DESC
		LIMIT 1`, check.ReleaseID, string(model.ModeCompile), check.TenantID); err != nil {
		return "", false, fmt.Errorf("read the project release check %s compiled: %w", check, err)
	}
	if len(projects) == 0 || projects[0] == "" {
		return "", false, nil
	}
	return projects[0], true, nil
}

// LockOverdueDrops locks every dependents drop's try that is starting or running
// and was written wait or longer ago by the database's clock.
func (r *deploymentsRepository) LockOverdueDrops(ctx context.Context, wait time.Duration) ([]*model.Deployment, error) {
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments
		WHERE mode = $1 AND status IN ($2, $3) AND created_at <= now() - make_interval(secs => $4)
		ORDER BY created_at
		FOR UPDATE SKIP LOCKED`, string(model.ModeDependentsDrop), string(model.StatusStarting), string(model.StatusRunning),
		wait.Seconds()); err != nil {
		return nil, fmt.Errorf("lock the overdue dependents drops: %w", err)
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = r.toAggregate(row)
	}
	return out, nil
}

// offlineModes are the worker modes whose deployments fail once their worker
// stays offline past the moment no pod of them can run
// (model.Mode.SettledWhileOffline).
func offlineModes() []model.Mode {
	var out []model.Mode
	for _, m := range model.WorkerModes() {
		if m.SettledWhileOffline() {
			out = append(out, m)
		}
	}
	return out
}

// workerModes binds model.WorkerModes as a text[] query parameter.
func workerModes() any { return pq.Array(model.ModeStrings(model.WorkerModes())) }

// LoadForWorker locks and returns the deployment id names, in whatever
// status, when the worker runs deployments of its mode (model.WorkerModes):
// the attempt or try a Progress, an Exit or a delivered file names. It
// returns sql.ErrNoRows when there is none.
func (r *deploymentsRepository) LoadForWorker(ctx context.Context, id uuid.UUID) (*model.Deployment, error) {
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments
		WHERE id = $1 AND mode = ANY($2)
		FOR UPDATE`, id, workerModes()); err != nil {
		return nil, fmt.Errorf("load deployment %s: %w", id, err)
	}
	if len(rows) == 0 {
		return nil, sql.ErrNoRows
	}
	return r.toAggregate(rows[0]), nil
}

// LockAcceptedOnWorker locks and returns the deployments of the worker
// (model.WorkerModes) that it accepted and that still await an exit record.
func (r *deploymentsRepository) LockAcceptedOnWorker(ctx context.Context, tenantID, workerID string) ([]*model.Deployment, error) {
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments
		WHERE mode = ANY($1) AND tenant_id = $2 AND worker_id = $3 AND deployed_at IS NOT NULL AND exit_digest IS NULL
		  AND status IN (`+awaitingSQL+`)
		ORDER BY id
		FOR UPDATE`, workerModes(), tenantID, workerID); err != nil {
		return nil, fmt.Errorf("lock the attempts worker %s/%s accepted: %w", tenantID, workerID, err)
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = r.toAggregate(row)
	}
	return out, nil
}

// dbNow reads the database's time, which the settles of offline workers'
// stops and of unanswered Runs judge against.
func (r *deploymentsRepository) dbNow(ctx context.Context) (time.Time, error) {
	var now time.Time
	if err := r.exec.QueryRowContext(ctx, `SELECT now()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read the database's time: %w", err)
	}
	return now, nil
}

// loadLocked loads the deployments of ids, which the transaction already
// locked, in id order.
func (r *deploymentsRepository) loadLocked(ctx context.Context, ids []uuid.UUID) ([]*model.Deployment, error) {
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments WHERE id = ANY($1) ORDER BY id`, pq.Array(ids)); err != nil {
		return nil, err
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = r.toAggregate(row)
	}
	return out, nil
}

func (r *deploymentsRepository) LockStopsOfOfflineWorkers(ctx context.Context) ([]model.OfflineStop, time.Time, error) {
	return r.lockOffline(ctx, nil)
}

// LockOfflineTry locks the release check leg's node, or the schema Job's or
// dependents drop's try, id (model.Mode.SettledWhileOffline), as
// LockStopsOfOfflineWorkers would find it; found is false when it is no such
// try any more (its worker reconnected, it no longer awaits its exit record)
// or another transaction holds it.
func (r *deploymentsRepository) LockOfflineTry(ctx context.Context, id uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	stops, now, err := r.lockOffline(ctx, &id)
	if err != nil || len(stops) == 0 || !stops[0].Deployment.Mode().SettledWhileOffline() {
		return model.OfflineStop{}, now, false, err
	}
	return stops[0], now, true, nil
}

// lockOffline locks the attempts asked to stop, and the release check legs'
// nodes and the schema Job and dependents drop tries (offlineModes), that
// await their exit record while their worker has no working connection, past
// their start-by time, limited to the deployment only names when only is set;
// a row another transaction holds is skipped.
func (r *deploymentsRepository) lockOffline(ctx context.Context, only *uuid.UUID) ([]model.OfflineStop, time.Time, error) {
	now, err := r.dbNow(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}
	type stopped struct {
		ID     uuid.UUID `db:"id"`
		Since  time.Time `db:"since"`
		Recipe []byte    `db:"recipe"`
	}
	var locked []stopped
	if err := r.exec.SelectContext(ctx, &locked, `
		SELECT d.id, COALESCE(c.disconnected_since, c.valid_until, c.renewed_at, now()) AS since,
		       i.recipe
		FROM deployments d
		JOIN worker_connections c ON c.tenant_id = d.tenant_id AND c.worker_id = d.worker_id
		LEFT JOIN worker_intents i ON i.deployment_id = d.id AND i.kind = '`+workerconn.IntentKindRun+`'
		WHERE ((d.mode = $1 AND d.status = $2) OR (d.mode = ANY($3) AND d.status IN ($4, $5)))
		  AND d.exit_digest IS NULL
		  AND d.start_by IS NOT NULL AND d.start_by < now()
		  AND (c.valid_until IS NULL OR c.valid_until < now())
		  AND ($6::uuid IS NULL OR d.id = $6)
		ORDER BY d.id
		FOR UPDATE OF d SKIP LOCKED`, string(model.ModeProduction), string(model.StatusTerminating),
		pq.Array(model.ModeStrings(offlineModes())),
		string(model.StatusStarting), string(model.StatusRunning), only); err != nil {
		return nil, time.Time{}, fmt.Errorf("lock the stopped attempts of offline workers: %w", err)
	}
	if len(locked) == 0 {
		return nil, now, nil
	}
	ids := make([]uuid.UUID, len(locked))
	byID := make(map[uuid.UUID]stopped, len(locked))
	for i, l := range locked {
		ids[i], byID[l.ID] = l.ID, l
	}
	ds, err := r.loadLocked(ctx, ids)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("load the stopped attempts of offline workers: %w", err)
	}
	out := make([]model.OfflineStop, 0, len(ds))
	for _, d := range ds {
		l := byID[d.ID()]
		stop := model.OfflineStop{Deployment: d, OfflineSince: l.Since}
		if l.Recipe != nil {
			rec, err := recipe.Decode(l.Recipe)
			if err != nil {
				r.logger.Warn("The recipe of an attempt's Run intent cannot be read; its Job's deadline is the longest its mode's recipe can have carried",
					"attempt", d.ID(), "error", err)
			} else {
				stop.JobDeadline = time.Duration(rec.Job.DeadlineSeconds) * time.Second
			}
		}
		out = append(out, stop)
	}
	return out, now, nil
}

// LockUnansweredRun locks the first unanswered attempt or schema Job try
// (model.UnansweredRunModes), in id order, that skip does not name, together with its Run intent, so no instance numbers the Run
// while the transaction judges it; an attempt whose row or Run intent another
// transaction holds is skipped, and judged at a later pass. A worker with no
// lease row has never connected, and is offline since now.
func (r *deploymentsRepository) LockUnansweredRun(ctx context.Context, skip []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	now, err := r.dbNow(ctx)
	if err != nil {
		return model.UnansweredRun{}, time.Time{}, false, err
	}
	var locked []struct {
		ID             uuid.UUID    `db:"id"`
		RunSent        bool         `db:"run_sent"`
		Connected      bool         `db:"connected"`
		ConnectedSince sql.NullTime `db:"connected_since"`
		LeaseRanOut    bool         `db:"lease_ran_out"`
		OfflineSince   time.Time    `db:"offline_since"`
	}
	if err := r.exec.SelectContext(ctx, &locked, `
		SELECT d.id, i.number IS NOT NULL AS run_sent,
		       (c.held_by_instance IS NOT NULL AND c.valid_until > now()) IS TRUE AS connected,
		       c.connected_since,
		       (c.held_by_instance IS NOT NULL AND c.valid_until <= now()) IS TRUE AS lease_ran_out,
		       COALESCE(c.disconnected_since, c.valid_until, now()) AS offline_since
		FROM deployments d
		JOIN worker_intents i ON i.deployment_id = d.id AND i.kind = '`+workerconn.IntentKindRun+`' AND i.withdrawn_at IS NULL
		LEFT JOIN worker_connections c ON c.tenant_id = d.tenant_id AND c.worker_id = d.worker_id
		WHERE d.mode = ANY($1) AND d.status = $2 AND d.worker_id IS NOT NULL
		  AND d.deployed_at IS NULL AND d.exit_digest IS NULL
		  AND d.start_by IS NOT NULL AND d.start_by + make_interval(secs => $3) <= now()
		  AND NOT (d.id = ANY(COALESCE($4::uuid[], '{}')))
		ORDER BY d.id
		LIMIT 1
		FOR UPDATE OF d, i SKIP LOCKED`, pq.Array(model.ModeStrings(model.UnansweredRunModes())), string(model.StatusStarting),
		workerprotocol.UnansweredRunMargin.Seconds(), pq.Array(skip)); err != nil {
		return model.UnansweredRun{}, time.Time{}, false, fmt.Errorf("lock an unanswered Run of a worker: %w", err)
	}
	if len(locked) == 0 {
		return model.UnansweredRun{}, now, false, nil
	}
	l := locked[0]
	ds, err := r.loadLocked(ctx, []uuid.UUID{l.ID})
	if err != nil {
		return model.UnansweredRun{}, time.Time{}, false, fmt.Errorf("load the unanswered Run of attempt %s: %w", l.ID, err)
	}
	if len(ds) != 1 {
		return model.UnansweredRun{}, time.Time{}, false, fmt.Errorf("load the unanswered Run of attempt %s: %d rows", l.ID, len(ds))
	}
	return model.UnansweredRun{Deployment: ds[0], RunSent: l.RunSent, Worker: model.WorkerReach{
		Connected: l.Connected, ConnectedSince: l.ConnectedSince.Time, LeaseRanOut: l.LeaseRanOut, OfflineSince: l.OfflineSince,
	}}, now, true, nil
}

// LockEarlierAttempt reads the in-flight index (idx_deployments_in_flight),
// whose rows the worker holds once every earlier attempt is claimed, so a pass
// that finds none reads only the attempts that hold Job capacity.
func (r *deploymentsRepository) LockEarlierAttempt(ctx context.Context, skip []uuid.UUID) (*model.Deployment, bool, error) {
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments
		WHERE status IN ($1, $2, $3) AND worker_id IS NULL
		  AND NOT (id = ANY(COALESCE($4::uuid[], '{}')))
		ORDER BY id
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, string(model.StatusStarting), string(model.StatusRunning), string(model.StatusTerminating),
		pq.Array(skip)); err != nil {
		return nil, false, fmt.Errorf("lock a started deployment no worker holds: %w", err)
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return r.toAggregate(rows[0]), true, nil
}

// openStatusesSQL lists, as SQL literals, the statuses of a deployment that
// has not ended: pending and every status that holds Job capacity. LockOpenOfRun
// names them as literals so the planner can use idx_deployments_open_by_run,
// whose predicate lists the same set (TestExecutionSchemaMatchesContract pins
// the index to it).
var openStatusesSQL = func() string {
	statuses := append([]model.Status{model.StatusPending}, model.InFlightStatuses()...)
	quoted := make([]string, len(statuses))
	for i, s := range statuses {
		quoted[i] = "'" + string(s) + "'"
	}
	return strings.Join(quoted, ", ")
}()

// LockOpenOfRun locks the run's production rows that have not ended, in id
// order, waiting for a row another transaction holds. A row that transaction
// ended is not returned: the status is read again once its lock is released.
func (r *deploymentsRepository) LockOpenOfRun(ctx context.Context, runID string) ([]*model.Deployment, error) {
	id, err := uuid.Parse(runID)
	if err != nil {
		return nil, fmt.Errorf("run_id %q: %w", runID, err)
	}
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments
		WHERE run_id = $1 AND mode = $2 AND status IN (`+openStatusesSQL+`)
		ORDER BY id
		FOR UPDATE`, id, string(model.ModeProduction)); err != nil {
		return nil, fmt.Errorf("lock the open deployments of run %s: %w", runID, err)
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = r.toAggregate(row)
	}
	return out, nil
}
