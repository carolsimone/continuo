package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// WorkerIntentsChannel is the Postgres notification channel execution-controller
// notifies, naming the worker, after a transaction that wrote an intent
// commits: every instance wakes the connections it holds, and the one that
// holds the worker's lease numbers and sends the intent.
const WorkerIntentsChannel = "worker_intents"

// runIntentKind is worker_intents.kind of a Run intent.
const runIntentKind = workerconn.IntentKindRun

// workerIntentRepository writes a worker's intents within the transaction of
// its executor.
type workerIntentRepository struct {
	exec outbox.Executor
}

var _ repository.WorkerIntentRepository = (*workerIntentRepository)(nil)

// NewWorkerIntentRepository returns the worker_intents repository bound to
// exec, a *sqlx.DB or the *sqlx.Tx of the deciding transaction.
func NewWorkerIntentRepository(exec outbox.Executor) repository.WorkerIntentRepository {
	return &workerIntentRepository{exec: exec}
}

// tenantWorkerOrder ranks a tenant's workers (worker_connections c) for the
// one its work is handed to: a worker with a working connection first, then
// the one connected most recently, then by id. WorkerOf and
// admissionRepository.WorkerOffers both pick the first.
const tenantWorkerOrder = `(c.valid_until > now()) IS TRUE DESC, c.connected_since DESC NULLS LAST, c.worker_id`

func (r *workerIntentRepository) WorkerOf(ctx context.Context, tenantID string) (workerconn.TenantWorker, bool, error) {
	var workers []struct {
		ID       string `db:"worker_id"`
		Protocol uint32 `db:"protocol_version"`
	}
	if err := r.exec.SelectContext(ctx, &workers, `
		SELECT c.worker_id, coalesce(c.protocol_version, 0) AS protocol_version
		FROM worker_connections c
		WHERE c.tenant_id = $1
		  AND NOT EXISTS (SELECT 1 FROM worker_removals rm WHERE rm.tenant_id = c.tenant_id AND rm.worker_id = c.worker_id)
		ORDER BY `+tenantWorkerOrder+`
		LIMIT 1`, tenantID); err != nil {
		return workerconn.TenantWorker{}, false, fmt.Errorf("find the worker of tenant %s: %w", tenantID, err)
	}
	if len(workers) == 0 {
		return workerconn.TenantWorker{}, false, nil
	}
	return workerconn.TenantWorker{ID: workers[0].ID, Protocol: workers[0].Protocol}, true, nil
}

func (r *workerIntentRepository) AddRun(ctx context.Context, in workerconn.RunIntent) error {
	raw, err := recipe.Encode(in.Recipe)
	if err != nil {
		return err
	}
	var files []byte
	if len(in.Files) > 0 {
		places := make(map[string]filePlaceJSON, len(in.Files))
		for id, p := range in.Files {
			places[id] = filePlaceJSON{Location: p.Location, Output: p.Output, Folder: p.Folder}
		}
		if files, err = json.Marshal(places); err != nil {
			return fmt.Errorf("encode the file places of attempt %s: %w", in.Attempt, err)
		}
	}
	if _, err := r.exec.ExecContext(ctx, `
		INSERT INTO worker_intents (tenant_id, worker_id, deployment_id, kind, start_by, recipe, files)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		in.TenantID, in.WorkerID, in.Attempt, runIntentKind, in.StartBy, raw, files); err != nil {
		return fmt.Errorf("write the Run intent of attempt %s for worker %s/%s: %w", in.Attempt, in.TenantID, in.WorkerID, err)
	}
	return nil
}

func (r *workerIntentRepository) RunFile(ctx context.Context, id workerconn.Identity, attempt uuid.UUID, file string) (workerconn.FilePlace, bool, error) {
	var raw []sql.NullString
	if err := r.exec.SelectContext(ctx, &raw, `
		SELECT files::text FROM worker_intents
		WHERE tenant_id = $1 AND worker_id = $2 AND deployment_id = $3 AND kind = $4`,
		id.TenantID, id.WorkerID, attempt, runIntentKind); err != nil {
		return workerconn.FilePlace{}, false, fmt.Errorf("read the file places of attempt %s: %w", attempt, err)
	}
	if len(raw) == 0 || !raw[0].Valid {
		return workerconn.FilePlace{}, false, nil
	}
	var places map[string]filePlaceJSON
	if err := json.Unmarshal([]byte(raw[0].String), &places); err != nil {
		return workerconn.FilePlace{}, false, fmt.Errorf("read the file places of attempt %s: %w", attempt, err)
	}
	place, ok := places[file]
	return workerconn.FilePlace{Location: place.Location, Output: place.Output, Folder: place.Folder}, ok, nil
}

// filePlaceJSON is one file place as worker_intents.files holds it: folder is
// set on an output whose archive is kept member by member in the folder
// location names.
type filePlaceJSON struct {
	Location string `json:"location"`
	Output   bool   `json:"output,omitempty"`
	Folder   bool   `json:"folder,omitempty"`
}

// errAnotherTenantsAttempt is the error of a StopRun written for one tenant's
// worker that names an attempt of another tenant.
var errAnotherTenantsAttempt = errors.New("it names attempts of another tenant")

func (r *workerIntentRepository) AddStop(ctx context.Context, id workerconn.Identity, attempt uuid.UUID) error {
	return r.addWithoutRecipe(ctx, id, attempt, workerconn.IntentKindStop)
}

func (r *workerIntentRepository) AddStopRun(ctx context.Context, id workerconn.Identity, run uuid.UUID, attempts []uuid.UUID) error {
	var foreign []string
	if err := r.exec.SelectContext(ctx, &foreign, `
		SELECT id::text FROM deployments WHERE id = ANY($1::uuid[]) AND tenant_id <> $2 ORDER BY id`,
		pq.Array(attempts), id.TenantID); err != nil {
		return fmt.Errorf("read the tenants of the attempts of run %s: %w", run, err)
	}
	if len(foreign) > 0 {
		return fmt.Errorf("write the StopRun of run %s for worker %s/%s: %w: %s", run, id.TenantID, id.WorkerID, errAnotherTenantsAttempt,
			strings.Join(foreign, ", "))
	}
	var sent []struct {
		Attempts pq.StringArray `db:"attempts"`
	}
	if err := r.exec.SelectContext(ctx, &sent, `
		SELECT attempts::text[] AS attempts FROM worker_intents
		WHERE tenant_id = $1 AND worker_id = $2 AND kind = $3 AND run_id = $4 AND number IS NOT NULL`,
		id.TenantID, id.WorkerID, workerconn.IntentKindStopRun, run); err != nil {
		return fmt.Errorf("read the sent StopRuns of run %s for worker %s/%s: %w", run, id.TenantID, id.WorkerID, err)
	}
	named := map[string]bool{}
	for _, row := range sent {
		for _, a := range row.Attempts {
			named[a] = true
		}
	}
	unnamed := []uuid.UUID{}
	for _, a := range attempts {
		if !named[a.String()] {
			unnamed = append(unnamed, a)
		}
	}
	if len(unnamed) == 0 {
		return nil // the sent StopRuns already name each attempt and stop every Job of the run
	}
	if _, err := r.exec.ExecContext(ctx, `
		INSERT INTO worker_intents (tenant_id, worker_id, kind, run_id, attempts)
		VALUES ($1, $2, $3, $4, $5::uuid[])
		ON CONFLICT (tenant_id, worker_id, run_id) WHERE kind = '`+workerconn.IntentKindStopRun+`' AND number IS NULL AND withdrawn_at IS NULL
		DO UPDATE SET attempts = ARRAY(SELECT DISTINCT a FROM unnest(worker_intents.attempts || EXCLUDED.attempts) AS a ORDER BY a)`,
		id.TenantID, id.WorkerID, workerconn.IntentKindStopRun, run, pq.Array(unnamed)); err != nil {
		return fmt.Errorf("write the StopRun of run %s for worker %s/%s: %w", run, id.TenantID, id.WorkerID, err)
	}
	return nil
}

func (r *workerIntentRepository) AddClaim(ctx context.Context, id workerconn.Identity, attempt uuid.UUID) error {
	return r.addWithoutRecipe(ctx, id, attempt, workerconn.IntentKindClaim)
}

// addWithoutRecipe writes an intent of kind that carries no recipe and no
// start-by time. An attempt has at most one intent of each such kind: writing
// it again changes nothing.
func (r *workerIntentRepository) addWithoutRecipe(ctx context.Context, id workerconn.Identity, attempt uuid.UUID, kind string) error {
	if _, err := r.exec.ExecContext(ctx, `
		INSERT INTO worker_intents (tenant_id, worker_id, deployment_id, kind)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (deployment_id, kind) WHERE kind IN ('`+workerconn.IntentKindStop+`', '`+workerconn.IntentKindClaim+`') DO NOTHING`,
		id.TenantID, id.WorkerID, attempt, kind); err != nil {
		return fmt.Errorf("write the %s intent of attempt %s for worker %s/%s: %w", kind, attempt, id.TenantID, id.WorkerID, err)
	}
	return nil
}

func (r *workerIntentRepository) HoldLease(ctx context.Context, instance string, l workerconn.Lease) error {
	var epoch int64
	err := r.exec.QueryRowContext(ctx, `
		SELECT epoch FROM worker_connections
		WHERE tenant_id = $1 AND worker_id = $2 AND held_by_instance = $3 AND epoch = $4
		FOR UPDATE`, l.TenantID, l.WorkerID, instance, int64(l.Epoch)).Scan(&epoch) //nolint:gosec // G115: epochs stay far below 2^63.
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("hold the lease of worker %s/%s at epoch %d: %w", l.TenantID, l.WorkerID, l.Epoch, workerconn.ErrLeaseLost)
	}
	if err != nil {
		return fmt.Errorf("lock the lease of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	return nil
}

func (r *workerIntentRepository) WithdrawUnsentRun(ctx context.Context, attempt uuid.UUID, because pkgmodel.IntentWithdrawalReason) (bool, error) {
	res, err := r.exec.ExecContext(ctx, `
		UPDATE worker_intents SET withdrawn_at = now(), withdrawn_because = $3
		WHERE deployment_id = $1 AND kind = $2 AND number IS NULL AND withdrawn_at IS NULL`,
		attempt, runIntentKind, string(because))
	if err != nil {
		return false, fmt.Errorf("withdraw the Run intent of attempt %s: %w", attempt, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("withdraw the Run intent of attempt %s: %w", attempt, err)
	}
	return n > 0, nil
}

func (r *workerIntentRepository) SaveDoneUpTo(ctx context.Context, id workerconn.Identity, n uint64) error {
	if _, err := r.exec.ExecContext(ctx, `
		UPDATE worker_connections SET done_up_to = GREATEST(done_up_to, $3)
		WHERE tenant_id = $1 AND worker_id = $2`, id.TenantID, id.WorkerID, int64(n)); err != nil { //nolint:gosec // G115: intent numbers stay far below 2^63.
		return fmt.Errorf("save done up to %d of worker %s/%s: %w", n, id.TenantID, id.WorkerID, err)
	}
	return nil
}

// workerIntentSender numbers and lists a worker's intents in transactions of
// its own.
type workerIntentSender struct {
	db *sqlx.DB
}

var _ ports.WorkerIntentSender = (*workerIntentSender)(nil)

// NewWorkerIntentSender returns the sender that numbers intents on db.
func NewWorkerIntentSender(db *sqlx.DB) ports.WorkerIntentSender {
	return &workerIntentSender{db: db}
}

// intentRow is one intent as worker_intents holds it; a Stop and a Claim have
// no start-by time and no recipe, and a StopRun names a run and its attempts
// instead of one deployment. Mode, JobName, TaskID and AttemptNumber are the
// intent's deployment's, which name the Job a Claim's worker may adopt.
// TaskParams are the job_params of the attempt of a task a Run runs, NULL on
// every other intent.
type intentRow struct {
	Number        int64          `db:"number"`
	Kind          string         `db:"kind"`
	DeploymentID  uuid.NullUUID  `db:"deployment_id"`
	StartBy       sql.NullTime   `db:"start_by"`
	Recipe        []byte         `db:"recipe"`
	RunID         uuid.NullUUID  `db:"run_id"`
	Attempts      pq.StringArray `db:"attempts"`
	Mode          sql.NullString `db:"mode"`
	JobName       sql.NullString `db:"job_name"`
	TaskID        sql.NullString `db:"task_id"`
	AttemptNumber sql.NullInt64  `db:"attempt"`
	TaskParams    []byte         `db:"task_params"`
}

// awaitingSQL lists, as SQL literals, the statuses of an attempt that still
// awaits its result.
var awaitingSQL = func() string {
	quoted := []string{}
	for _, s := range []model.Status{model.StatusStarting, model.StatusRunning, model.StatusTerminating} {
		quoted = append(quoted, "'"+string(s)+"'")
	}
	return strings.Join(quoted, ", ")
}()

func (s *workerIntentSender) NumberAndList(ctx context.Context, instance string, l workerconn.Lease, above uint64) ([]workerconn.Intent, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin numbering intents: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var last int64
	err = tx.GetContext(ctx, &last, `
		SELECT last_intent FROM worker_connections
		WHERE tenant_id = $1 AND worker_id = $2 AND held_by_instance = $3 AND epoch = $4
		FOR UPDATE`, l.TenantID, l.WorkerID, instance, int64(l.Epoch)) //nolint:gosec // G115: epochs stay far below 2^63.
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("number the intents of worker %s/%s at epoch %d: %w", l.TenantID, l.WorkerID, l.Epoch, workerconn.ErrLeaseLost)
	}
	if err != nil {
		return nil, fmt.Errorf("lock the lease of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	// An intent is numbered above the number the worker says it acted on, even
	// when the saved counter is lower (the database was restored to an earlier
	// point), or the worker would skip it as acted on.
	last = max(last, int64(above)) //nolint:gosec // G115: intent numbers stay far below 2^63.
	var unsent []int64
	if err := tx.SelectContext(ctx, &unsent, `
		SELECT id FROM worker_intents
		WHERE tenant_id = $1 AND worker_id = $2 AND number IS NULL AND withdrawn_at IS NULL
		ORDER BY id
		FOR UPDATE`, l.TenantID, l.WorkerID); err != nil {
		return nil, fmt.Errorf("lock the unsent intents of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	for _, id := range unsent {
		last++
		if _, err := tx.ExecContext(ctx, `UPDATE worker_intents SET number = $2, numbered_at = now() WHERE id = $1`, id, last); err != nil {
			return nil, fmt.Errorf("number intent %d of worker %s/%s: %w", id, l.TenantID, l.WorkerID, err)
		}
	}
	if len(unsent) > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE worker_connections SET last_intent = $3 WHERE tenant_id = $1 AND worker_id = $2`,
			l.TenantID, l.WorkerID, last); err != nil {
			return nil, fmt.Errorf("save the last intent number of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
		}
	}
	var rows []intentRow
	if err := tx.SelectContext(ctx, &rows, `
		SELECT i.number, i.kind, i.deployment_id, i.start_by, i.recipe, i.run_id, i.attempts::text[] AS attempts,
		       d.mode, d.job_name, d.job_params->>'task_id' AS task_id, d.attempt,
		       CASE WHEN i.kind = '`+workerconn.IntentKindRun+`' AND d.mode = '`+string(model.ModeProduction)+`' THEN d.job_params END AS task_params
		FROM worker_intents i
		LEFT JOIN deployments d ON d.id = i.deployment_id
		WHERE i.tenant_id = $1 AND i.worker_id = $2 AND i.number > $3 AND i.withdrawn_at IS NULL
		  AND (i.kind IN ('`+workerconn.IntentKindStop+`', '`+workerconn.IntentKindStopRun+`')
		       OR (d.status IN (`+awaitingSQL+`) AND d.exit_digest IS NULL))
		ORDER BY i.number`, l.TenantID, l.WorkerID, int64(above)); err != nil { //nolint:gosec // G115: intent numbers stay far below 2^63.
		return nil, fmt.Errorf("list the intents of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit the numbered intents of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	out := make([]workerconn.Intent, 0, len(rows))
	for _, row := range rows {
		in := workerconn.Intent{Identity: l.Identity, Number: uint64(row.Number), //nolint:gosec // G115: numbers are positive.
			Kind: row.Kind, Attempt: row.DeploymentID.UUID, Run: row.RunID.UUID}
		for _, a := range row.Attempts {
			id, err := uuid.Parse(a)
			if err != nil {
				return nil, fmt.Errorf("intent %d of worker %s/%s names attempt %q: %w", row.Number, l.TenantID, l.WorkerID, a, err)
			}
			in.Attempts = append(in.Attempts, id)
		}
		if row.Kind == workerconn.IntentKindClaim {
			in.Adoptable = model.AdoptableJobOf(model.Mode(row.Mode.String), row.JobName.String, row.TaskID.String,
				int(row.AttemptNumber.Int64))
		}
		if row.Kind == workerconn.IntentKindRun {
			rec, err := recipe.Decode(row.Recipe)
			if err != nil {
				return nil, fmt.Errorf("intent %d of worker %s/%s: %w", row.Number, l.TenantID, l.WorkerID, err)
			}
			in.StartBy, in.Recipe = row.StartBy.Time, rec
			if in.TaskAttempt, err = taskAttemptOf(l.TenantID, row.TaskParams); err != nil {
				return nil, fmt.Errorf("intent %d of worker %s/%s: %w", row.Number, l.TenantID, l.WorkerID, err)
			}
		}
		out = append(out, in)
	}
	return out, nil
}

// taskAttemptOf names the attempt of a task whose job_params params holds, of
// tenantID; nil when params is NULL, on the Run of any other Job.
func taskAttemptOf(tenantID string, params []byte) (*workerconn.TaskAttempt, error) {
	if params == nil {
		return nil, nil
	}
	var dto serialization.DeployTaskDTO
	if err := json.Unmarshal(params, &dto); err != nil {
		return nil, fmt.Errorf("read the attempt its job_params name: %w", err)
	}
	cmd := dto.ToDomain()
	cmd.TenantID = tenantID
	return model.TaskAttemptOf(cmd), nil
}

// IntentNotifier notifies WorkerIntentsChannel, naming the worker
// (`<tenant>/<worker>`), after a transaction that wrote one of its intents
// committed.
type IntentNotifier struct {
	db *sqlx.DB
}

var _ ports.IntentNotifier = (*IntentNotifier)(nil)

// NewIntentNotifier returns the notifier that notifies on db.
func NewIntentNotifier(db *sqlx.DB) *IntentNotifier { return &IntentNotifier{db: db} }

// Notify sends one notification naming the worker id names.
func (n *IntentNotifier) Notify(ctx context.Context, id workerconn.Identity) error {
	if _, err := n.db.ExecContext(ctx, `SELECT pg_notify($1, $2)`, WorkerIntentsChannel, id.TenantID+"/"+id.WorkerID); err != nil {
		return fmt.Errorf("notify the new intent of worker %s/%s: %w", id.TenantID, id.WorkerID, err)
	}
	return nil
}
