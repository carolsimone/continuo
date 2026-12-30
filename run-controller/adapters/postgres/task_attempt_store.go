package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// loadAttempt reads one of the tenant's task_attempts rows with FOR UPDATE, and
// what the attempt keeps of its node telemetry, without its query list. A missing
// row yields found == false and no error.
func loadAttempt(ctx context.Context, tx *sqlx.Tx, tenantID string, taskID uuid.UUID, attempt int32) (run.Attempt, bool, error) {
	var row taskAttemptRow
	err := tx.GetContext(ctx, &row, `
		SELECT a.task_id, a.attempt, a.job_name, a.status, a.failure_class, a.failure_reason,
		       a.dispatched_at, a.queued_at, a.started_at, a.finished_at,
		       a.execution_seconds, a.exit_code, a.error_message, a.log_s3_key,
		       a.run_results_uri, a.parse_cache, a.parse_cache_reason, a.dependents_check_findings, a.timeout_seconds,
		       `+attemptTelemetryColumns+`
		FROM task_attempts a `+attemptTelemetryJoin+`
		WHERE a.tenant_id = $3 AND a.task_id = $1 AND a.attempt = $2
		FOR UPDATE OF a`, taskID, attempt, tenantID)
	if errors.Is(err, sql.ErrNoRows) {
		return run.Attempt{}, false, nil
	}
	if err != nil {
		return run.Attempt{}, false, fmt.Errorf("load attempt %d of task_id %s: %w", attempt, taskID, err)
	}
	a, err := attemptFromRow(row)
	if err != nil {
		return run.Attempt{}, false, fmt.Errorf("load attempt %d of task_id %s: %w", attempt, taskID, err)
	}
	return a, true, nil
}

// attemptFromRow maps a task_attempts row, with the node telemetry joined to it,
// onto the domain attempt; it fails on stored dependents check findings or query
// totals it cannot decode.
func attemptFromRow(r taskAttemptRow) (run.Attempt, error) {
	findings, err := dependentsCheckFindingsFromColumn(r.DependentsCheckFindings)
	if err != nil {
		return run.Attempt{}, err
	}
	telemetry, err := r.telemetry()
	if err != nil {
		return run.Attempt{}, err
	}
	dispatched := r.DispatchedAt
	return run.Attempt{
		TaskID:           r.TaskID,
		Number:           r.Attempt,
		JobName:          r.JobName,
		Status:           run.AttemptStatus(r.Status),
		FailureClass:     r.FailureClass,
		FailureReason:    r.FailureReason,
		DispatchedAt:     &dispatched,
		QueuedAt:         r.QueuedAt,
		StartedAt:        r.StartedAt,
		FinishedAt:       r.FinishedAt,
		ExecutionSeconds: r.ExecutionSeconds,
		ExitCode:         r.ExitCode,
		ErrorMessage:     r.ErrorMessage,
		LogS3Key:         r.LogS3Key,
		RunResultsURI:    r.RunResultsURI,
		ParseCache:       r.ParseCache,
		ParseCacheReason: r.ParseCacheReason,
		DependentsCheck:  findings,
		Timeout:          secondsOf(r.TimeoutSeconds),
		Telemetry:        telemetry,
	}, nil
}

// saveAttempt inserts the tenant's attempt, or replaces every fact of the stored
// one with the same (tenant_id, task_id, attempt), saved at savedAt on
// run-controller's clock. Every save carries the attempt's DispatchedAt, as the
// column has no default and Postgres checks NOT NULL before ON CONFLICT: it is
// stored on insert and left alone on replace, as timeout_seconds, written only by
// addAttempts at the attempt's dispatch, is. last_report_at is savedAt and never
// moves backwards. next_check_at is NextCheckIn after savedAt when that is set,
// NULL once the attempt has ended (a final attempt's NextCheckIn is ignored), and
// otherwise left as it is. The same statement replaces what reports told of the
// attempt's node telemetry, in the row addAttempts stored; it writes that row
// only when one of those facts differs, and never adds one. A query list, which
// only the report of an attempt's end carries, takes a statement of its own
// (storeQueryList).
func saveAttempt(ctx context.Context, tx *sqlx.Tx, tenantID string, a run.Attempt, savedAt time.Time) error {
	checkIn := a.NextCheckIn
	if a.Status.IsFinal() {
		checkIn = 0
	}
	findings, err := dependentsCheckFindingsColumn(a.DependentsCheck)
	if err != nil {
		return fmt.Errorf("save attempt %d of task_id %s: %w", a.Number, a.TaskID, err)
	}
	var telemetry run.AttemptTelemetry
	if a.Telemetry != nil {
		telemetry = *a.Telemetry
	}
	measured, err := measuredColumnsOf(telemetry.Measured)
	if err != nil {
		return fmt.Errorf("save attempt %d of task_id %s: %w", a.Number, a.TaskID, err)
	}
	const (
		toldColumns = `job_created_at, pod_has_machine_at, pod_name, machine_name, memory_limit_bytes,
			     main_container_started_at, code_started_at, runtime_exited_at,
			     cpu_time_seconds, memory_peak_bytes, runtime_start_seconds, warehouse_time_seconds, runtime_work_seconds, query_totals`
		toldValues = `$23::timestamptz, $24::timestamptz, NULLIF($25::text, ''), NULLIF($26::text, ''), $36::bigint,
			     $27::timestamptz, $28::timestamptz, $29::timestamptz,
			     $30::float8, $31::bigint, $32::float8, $33::float8, $34::float8, $35::jsonb`
	)
	_, err = tx.ExecContext(ctx, `
		WITH telemetry AS (
			UPDATE attempt_telemetry
			SET (`+toldColumns+`)
			  = ROW(`+toldValues+`)
			WHERE $22::boolean AND tenant_id = $19 AND task_id = $1 AND attempt = $2
			  AND (`+toldColumns+`)
			      IS DISTINCT FROM ROW(`+toldValues+`)
		)
		INSERT INTO task_attempts (
			tenant_id, task_id, attempt, job_name, status, failure_class, failure_reason,
			dispatched_at, queued_at, started_at, finished_at,
			execution_seconds, exit_code, error_message, log_s3_key,
			run_results_uri, parse_cache, parse_cache_reason, dependents_check_findings, last_report_at, next_check_at)
		VALUES ($19, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $20::jsonb, $21::timestamptz,
		        CASE WHEN $18::float8 > 0 THEN $21::timestamptz + make_interval(secs => $18::float8) END)
		ON CONFLICT (tenant_id, task_id, attempt) DO UPDATE SET
			job_name           = EXCLUDED.job_name,
			status             = EXCLUDED.status,
			failure_class      = EXCLUDED.failure_class,
			failure_reason     = EXCLUDED.failure_reason,
			queued_at          = EXCLUDED.queued_at,
			started_at         = EXCLUDED.started_at,
			finished_at        = EXCLUDED.finished_at,
			execution_seconds  = EXCLUDED.execution_seconds,
			exit_code          = EXCLUDED.exit_code,
			error_message      = EXCLUDED.error_message,
			log_s3_key         = EXCLUDED.log_s3_key,
			run_results_uri    = EXCLUDED.run_results_uri,
			parse_cache        = EXCLUDED.parse_cache,
			parse_cache_reason = EXCLUDED.parse_cache_reason,
			dependents_check_findings = EXCLUDED.dependents_check_findings,
			last_report_at     = GREATEST(task_attempts.last_report_at, EXCLUDED.last_report_at),
			next_check_at      = CASE WHEN EXCLUDED.status IN ('succeeded', 'failed', 'stopped') THEN NULL
			                          WHEN $18::float8 > 0 THEN EXCLUDED.next_check_at
			                          ELSE task_attempts.next_check_at END`,
		a.TaskID, a.Number, a.JobName, string(a.Status), a.FailureClass, a.FailureReason,
		a.DispatchedAt, a.QueuedAt, a.StartedAt, a.FinishedAt,
		a.ExecutionSeconds, a.ExitCode, a.ErrorMessage, a.LogS3Key,
		a.RunResultsURI, a.ParseCache, a.ParseCacheReason, checkIn.Seconds(), tenantID, findings, savedAt,
		a.Telemetry != nil, telemetry.JobCreatedAt, telemetry.PodHasMachineAt, telemetry.PodName, telemetry.MachineName,
		telemetry.MainContainerStartedAt, telemetry.CodeStartedAt, telemetry.RuntimeExitedAt,
		measured.CPUTimeSeconds, measured.MemoryPeakBytes, measured.RuntimeStartSeconds, measured.WarehouseTimeSeconds,
		measured.RuntimeWorkSeconds, measured.QueryTotals, telemetry.MemoryLimitBytes)
	if err != nil {
		return fmt.Errorf("save attempt %d of task_id %s: %w", a.Number, a.TaskID, err)
	}
	if len(telemetry.Measured.Queries) > 0 {
		return storeQueryList(ctx, tx, tenantID, a.TaskID, a.Number, telemetry.Measured.Queries, savedAt)
	}
	return nil
}

// addAttempts inserts the tenant's attempts run-controller has just dispatched,
// with one statement over arrays: each with its dispatched_at, run-controller's
// time of the dispatch, which every attempt must carry (the column has no
// default), next_check_at NextCheckIn after its dispatched_at, and its timeout in
// whole seconds (timeout_seconds, NULL when it has none). The same statement
// inserts the attempt_telemetry row of each one that keeps node telemetry, with
// when its task was ready: reports tell the rest.
func addAttempts(ctx context.Context, tx *sqlx.Tx, tenantID string, attempts []run.Attempt) error {
	n := len(attempts)
	if n == 0 {
		return nil
	}
	taskIDs, numbers := make([]uuid.UUID, n), make([]int32, n)
	jobNames, statuses := make([]string, n), make([]string, n)
	dispatched, checkIn, timeouts := make([]*time.Time, n), make([]float64, n), make([]int64, n)
	keepsTelemetry, taskReady := make([]bool, n), make([]*time.Time, n)
	for i, a := range attempts {
		taskIDs[i], numbers[i], jobNames[i], statuses[i] = a.TaskID, a.Number, a.JobName, string(a.Status)
		dispatched[i], checkIn[i], timeouts[i] = a.DispatchedAt, a.NextCheckIn.Seconds(), int64(a.Timeout/time.Second)
		if a.Telemetry != nil {
			keepsTelemetry[i], taskReady[i] = true, a.Telemetry.TaskReadyAt
		}
	}
	_, err := tx.ExecContext(ctx, `
		WITH u AS (
			SELECT * FROM unnest($1::uuid[], $2::int[], $3::text[], $4::text[], $5::timestamptz[], $6::float8[], $8::bigint[],
			                     $9::boolean[], $10::timestamptz[])
			     AS u(task_id, attempt, job_name, status, dispatched_at, check_in, timeout_seconds, keeps_telemetry, task_ready_at)
		), attempts AS (
			INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, dispatched_at, next_check_at, timeout_seconds)
			SELECT $7, task_id, attempt, job_name, status, dispatched_at,
			       CASE WHEN check_in > 0 THEN dispatched_at + make_interval(secs => check_in) END,
			       NULLIF(timeout_seconds, 0)
			FROM u
		)
		INSERT INTO attempt_telemetry (tenant_id, task_id, attempt, task_ready_at)
		SELECT $7, task_id, attempt, task_ready_at FROM u WHERE keeps_telemetry`,
		pq.Array(taskIDs), pq.Array(numbers), pq.Array(jobNames), pq.Array(statuses), pq.Array(dispatched), pq.Array(checkIn),
		tenantID, pq.Array(timeouts), pq.Array(keepsTelemetry), pq.Array(taskReady))
	if err != nil {
		return fmt.Errorf("add %d attempts: %w", n, err)
	}
	return nil
}

// requestStops asks the current attempt of each stopping task of the tenant's
// run to stop, when that attempt is open: stop_requested_at is cancelledAt,
// run-controller's time of the cancel, checks_sent restarts at 0 so the re-sends
// of the cancel count from the stop, and next_check_at is
// run.NextStopCheckAfter(0) after cancelledAt. It returns those attempts, in task
// id order.
func requestStops(ctx context.Context, tx *sqlx.Tx, tenantID string, runID uuid.UUID, cancelledAt time.Time) ([]run.StopTarget, error) {
	var rows []struct {
		TaskID     uuid.UUID `db:"task_id"`
		Attempt    int32     `db:"attempt"`
		JobName    string    `db:"job_name"`
		ChecksSent int       `db:"checks_sent"`
	}
	if err := tx.SelectContext(ctx, &rows, `
		UPDATE task_attempts a
		SET stop_requested_at = $4::timestamptz,
		    checks_sent       = 0,
		    next_check_at     = $4::timestamptz + make_interval(secs => $2::float8)
		FROM tasks t
		WHERE a.tenant_id = t.tenant_id
		  AND a.task_id = t.task_id
		  AND a.attempt = t.attempt
		  AND t.tenant_id = $3
		  AND t.run_id = $1
		  AND t.status = 'stopping'
		  AND a.status IN ('dispatched', 'queued', 'running')
		RETURNING a.task_id, a.attempt, a.job_name, a.checks_sent`,
		runID, run.NextStopCheckAfter(0).Seconds(), tenantID, cancelledAt); err != nil {
		return nil, fmt.Errorf("request the stops of run %s: %w", runID, err)
	}
	targets := make([]run.StopTarget, 0, len(rows))
	for _, r := range rows {
		targets = append(targets, run.StopTarget{TaskID: r.TaskID, Attempt: r.Attempt, JobName: r.JobName, ChecksSent: r.ChecksSent})
	}
	slices.SortFunc(targets, func(x, y run.StopTarget) int { return strings.Compare(x.TaskID.String(), y.TaskID.String()) })
	return targets, nil
}

// failureReasons reads the failure reason of every failed task_attempts row
// of the tenant's task, in attempt order, in the bound transaction.
func failureReasons(ctx context.Context, tx *sqlx.Tx, tenantID string, taskID uuid.UUID) ([]model.FailureReason, error) {
	var reasons []string
	if err := tx.SelectContext(ctx, &reasons, `
		SELECT coalesce(failure_reason, '') FROM task_attempts
		WHERE tenant_id = $1 AND task_id = $2 AND status = $3
		ORDER BY attempt`, tenantID, taskID, string(run.AttemptFailed)); err != nil {
		return nil, fmt.Errorf("read the failures of task_id %s: %w", taskID, err)
	}
	return reasonsOf(reasons), nil
}

// reasonsOf are the stored failure reasons as the domain names them.
func reasonsOf(stored []string) []model.FailureReason {
	out := make([]model.FailureReason, len(stored))
	for i, r := range stored {
		out[i] = model.FailureReason(r)
	}
	return out
}
