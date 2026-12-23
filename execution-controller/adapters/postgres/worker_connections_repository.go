package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/lib/pq"
)

// workerConnectionsExecutor is the subset of *sqlx.DB the repository uses.
type workerConnectionsExecutor interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

type workerConnectionRepository struct {
	exec workerConnectionsExecutor
}

// NewWorkerConnectionRepository returns the repository.WorkerConnectionRepository
// over worker_connections. Each call is a statement of its own.
func NewWorkerConnectionRepository(exec workerConnectionsExecutor) repository.WorkerConnectionRepository {
	return &workerConnectionRepository{exec: exec}
}

var _ repository.WorkerConnectionRepository = (*workerConnectionRepository)(nil)

func (r *workerConnectionRepository) Take(ctx context.Context, t workerconn.Taking, validFor time.Duration) (workerconn.Lease, time.Time, error) {
	var epoch, doneUpTo int64
	var dbNow time.Time
	// offline locks the worker's row, whatever its state, and only then reads
	// whether it has no working connection and since when: its last
	// connection closed, or its lease ran out. A take that waits for another
	// take's or a release's lock reads the row as that one committed it: held
	// after a take (no spell), released after a release (a spell). taken reads
	// offline, so offline locks the row before taken updates it (a row the
	// same statement already updated is one FOR UPDATE skips). The spell that ends now is added to its histogram
	// bucket only when the lease is taken. A removed worker's row yields
	// nothing to insert, so the statement neither inserts nor updates, and
	// returns no row. A Hello that named no Job capacity stores none, and
	// one beyond the column's integer is stored as its largest value. The time
	// returned is clock_timestamp(), read once the row was free and written:
	// now() is when the statement started to wait for it.
	err := r.exec.QueryRowContext(ctx, `
		WITH locked AS (
		    SELECT disconnected_since, valid_until
		      FROM worker_connections
		     WHERE tenant_id = $1::varchar AND worker_id = $2::varchar
		       FOR UPDATE
		), offline AS (
		    SELECT coalesce(disconnected_since, valid_until) AS since
		      FROM locked
		     WHERE valid_until IS NULL OR valid_until <= now()
		), taken AS (
		    INSERT INTO worker_connections AS w (tenant_id, worker_id, held_by_instance, epoch, connected_since,
		                                         disconnected_since, from_address, valid_until, ready, failed_check,
		                                         version, clock_offset_seconds, renewed_at, job_capacity, checks)
		    SELECT $1::varchar, $2::varchar, $3::text, 1, now(), NULL::timestamptz, NULLIF($4::text, ''),
		           now() + make_interval(secs => $5), $6::boolean, NULLIF($7::text, ''),
		           NULLIF($8::text, ''), $9::double precision, now(), NULLIF(LEAST($11::bigint, 2147483647), 0), $12::jsonb
		      FROM (SELECT 1) AS one LEFT JOIN offline ON true
		     WHERE NOT EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = $1::varchar AND r.worker_id = $2::varchar)
		    ON CONFLICT (tenant_id, worker_id) DO UPDATE SET
		        held_by_instance     = EXCLUDED.held_by_instance,
		        epoch                = w.epoch + 1,
		        connected_since      = now(),
		        disconnected_since   = NULL,
		        from_address         = EXCLUDED.from_address,
		        valid_until          = EXCLUDED.valid_until,
		        ready                = EXCLUDED.ready,
		        failed_check         = EXCLUDED.failed_check,
		        version              = EXCLUDED.version,
		        clock_offset_seconds = EXCLUDED.clock_offset_seconds,
		        renewed_at           = EXCLUDED.renewed_at,
		        job_capacity         = EXCLUDED.job_capacity,
		        checks               = EXCLUDED.checks
		    RETURNING w.epoch, w.done_up_to
		), spell AS (
		    SELECT greatest(extract(epoch FROM now() - since)::double precision, 0) AS seconds
		      FROM offline
		     WHERE since IS NOT NULL AND EXISTS (SELECT 1 FROM taken)
		), recorded AS (
		    INSERT INTO worker_offline_spells AS o (tenant_id, worker_id, upper_bound, spells, seconds)
		    SELECT $1::varchar, $2::varchar,
		           coalesce((SELECT min(b) FROM unnest($10::double precision[]) b WHERE b >= spell.seconds), 'Infinity'),
		           1, spell.seconds
		      FROM spell
		    ON CONFLICT (tenant_id, worker_id, upper_bound) DO UPDATE SET
		        spells  = o.spells + 1,
		        seconds = o.seconds + EXCLUDED.seconds
		)
		SELECT epoch, done_up_to, clock_timestamp() FROM taken`,
		t.TenantID, t.WorkerID, t.Instance, t.FromAddress, validFor.Seconds(), t.Ready, t.FailedCheck,
		t.Version, clockOffsetParam(t.ClockOffset), pq.Array(workerconn.OfflineSpellBounds), int64(t.JobCapacity),
		checksParam(t.Checks),
	).Scan(&epoch, &doneUpTo, &dbNow)
	if errors.Is(err, sql.ErrNoRows) {
		return workerconn.Lease{}, time.Time{}, fmt.Errorf("take the lease of worker %s/%s: %w", t.TenantID, t.WorkerID, workerconn.ErrWorkerRemoved)
	}
	if err != nil {
		return workerconn.Lease{}, time.Time{}, fmt.Errorf("take the lease of worker %s/%s: %w", t.TenantID, t.WorkerID, err)
	}
	if epoch < 0 || doneUpTo < 0 {
		return workerconn.Lease{}, time.Time{}, fmt.Errorf("the lease of worker %s/%s holds a negative epoch or done_up_to", t.TenantID, t.WorkerID)
	}
	return workerconn.Lease{Identity: t.Identity, Epoch: uint64(epoch), DoneUpTo: uint64(doneUpTo)}, dbNow, nil //nolint:gosec // G115: both checked non-negative above
}

// checkRow is one check result as worker_connections.checks stores it; off
// is left out of a check that is not off.
type checkRow struct {
	Check     string     `json:"check"`
	Passed    bool       `json:"passed"`
	Problem   string     `json:"problem"`
	CheckedAt *time.Time `json:"checked_at"`
	Running   bool       `json:"running"`
	Off       bool       `json:"off,omitempty"`
}

// checksParam is the check results as the jsonb column stores them: NULL
// when the worker reported none.
func checksParam(results []workerconn.CheckResult) sql.NullString {
	if len(results) == 0 {
		return sql.NullString{}
	}
	rows := make([]checkRow, 0, len(results))
	for _, r := range results {
		row := checkRow{Check: string(r.Check), Passed: r.Passed, Problem: r.Problem, Running: r.Running, Off: r.Off}
		if !r.CheckedAt.IsZero() {
			at := r.CheckedAt.UTC()
			row.CheckedAt = &at
		}
		rows = append(rows, row)
	}
	// A slice of checkRow always marshals.
	raw, _ := json.Marshal(rows)
	return sql.NullString{String: string(raw), Valid: true}
}

// checksOf reads the jsonb column: no result when it is NULL.
func checksOf(raw []byte) ([]workerconn.CheckResult, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var rows []checkRow
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, err
	}
	out := make([]workerconn.CheckResult, 0, len(rows))
	for _, row := range rows {
		r := workerconn.CheckResult{Check: pkgmodel.WorkerCheck(row.Check), Passed: row.Passed, Problem: row.Problem, Running: row.Running,
			Off: row.Off}
		if row.CheckedAt != nil {
			r.CheckedAt = *row.CheckedAt
		}
		out = append(out, r)
	}
	return out, nil
}

// clockOffsetParam is a clock offset as the nullable column stores it: NULL
// while the worker has reported none.
func clockOffsetParam(o workerconn.ClockOffset) sql.NullFloat64 {
	return sql.NullFloat64{Float64: o.Seconds, Valid: o.Known}
}

// epochParam returns a lease's epoch as the bigint the column stores. An epoch
// is raised by one per connection from 0, so it never nears the bigint's
// limit; one above it is clamped and then matches no row.
func epochParam(epoch uint64) int64 {
	if epoch > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(epoch) //nolint:gosec // G115: bounds-checked above
}

func (r *workerConnectionRepository) Renew(ctx context.Context, instance string, held []workerconn.Lease, validFor time.Duration) (time.Time, []workerconn.LostLease, error) {
	tenants := make([]string, len(held))
	workers := make([]string, len(held))
	epochs := make([]int64, len(held))
	for i, l := range held {
		tenants[i], workers[i], epochs[i] = l.TenantID, l.WorkerID, epochParam(l.Epoch)
	}
	// One row always comes back: the database's time once every row was free
	// and written (clock_timestamp(), as in Take), and the position in held of
	// each lease the update did not renew, with whether its worker was removed.
	var dbNow time.Time
	var lostAt []int64
	var lostRemoved []bool
	err := r.exec.QueryRowContext(ctx, `
		WITH h AS (
		    SELECT * FROM unnest($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY AS h(tenant_id, worker_id, epoch, at)
		), renewed AS (
		    UPDATE worker_connections w
		       SET valid_until = now() + make_interval(secs => $5), renewed_at = now()
		      FROM h
		     WHERE w.tenant_id = h.tenant_id AND w.worker_id = h.worker_id AND w.epoch = h.epoch
		       AND w.held_by_instance = $1
		       AND NOT EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = w.tenant_id AND r.worker_id = w.worker_id)
		    RETURNING h.at
		), lost AS (
		    SELECT h.at,
		           EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = h.tenant_id AND r.worker_id = h.worker_id) AS removed
		      FROM h
		     WHERE h.at NOT IN (SELECT at FROM renewed)
		)
		SELECT clock_timestamp(), coalesce(array_agg(at), '{}'), coalesce(array_agg(removed), '{}') FROM lost`,
		instance, pq.Array(tenants), pq.Array(workers), pq.Array(epochs), validFor.Seconds(),
	).Scan(&dbNow, pq.Array(&lostAt), pq.Array(&lostRemoved))
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("renew the %d worker leases of instance %s: %w", len(held), instance, err)
	}
	lost := make([]workerconn.LostLease, 0, len(lostAt))
	for i, at := range lostAt {
		if at < 1 || at > int64(len(held)) || i >= len(lostRemoved) {
			return time.Time{}, nil, fmt.Errorf("renew the worker leases of instance %s: the statement named lease %d of %d", instance, at, len(held))
		}
		loss := workerconn.LossTaken
		if lostRemoved[i] {
			loss = workerconn.LossRemoved
		}
		lost = append(lost, workerconn.LostLease{Lease: held[at-1], Loss: loss})
	}
	return dbNow, lost, nil
}

func (r *workerConnectionRepository) Release(ctx context.Context, instance string, l workerconn.Lease, reason workerconn.DisconnectReason) error {
	// The disconnect is counted whether or not the update matched;
	// workerconn.NoDisconnect is the empty reason, which inserts nothing.
	_, err := r.exec.ExecContext(ctx, `
		WITH released AS (
		    UPDATE worker_connections
		       SET held_by_instance = NULL, valid_until = NULL, disconnected_since = now()
		     WHERE tenant_id = $1 AND worker_id = $2 AND epoch = $3 AND held_by_instance = $4
		)
		INSERT INTO worker_disconnects AS d (tenant_id, worker_id, reason, total)
		SELECT $1, $2, $5, 1 WHERE $5 <> ''
		ON CONFLICT (tenant_id, worker_id, reason) DO UPDATE SET total = d.total + 1`,
		l.TenantID, l.WorkerID, epochParam(l.Epoch), instance, string(reason))
	if err != nil {
		return fmt.Errorf("release the lease of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	return nil
}

func (r *workerConnectionRepository) Report(ctx context.Context, instance string, l workerconn.Lease, rep workerconn.CheckReport) error {
	_, err := r.exec.ExecContext(ctx, `
		UPDATE worker_connections
		   SET ready = $5, failed_check = NULLIF($6, ''), clock_offset_seconds = $7, checks = $8::jsonb
		 WHERE tenant_id = $1 AND worker_id = $2 AND epoch = $3 AND held_by_instance = $4`,
		l.TenantID, l.WorkerID, epochParam(l.Epoch), instance, rep.Ready, rep.FailedCheck, clockOffsetParam(rep.ClockOffset),
		checksParam(rep.Checks))
	if err != nil {
		return fmt.Errorf("record the checks of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	return nil
}

func (r *workerConnectionRepository) CountTakeover(ctx context.Context, id workerconn.Identity) (workerconn.Holder, error) {
	var instance, from sql.NullString
	var epoch int64
	err := r.exec.QueryRowContext(ctx, `
		UPDATE worker_connections SET takeovers = takeovers + 1
		 WHERE tenant_id = $1 AND worker_id = $2
		RETURNING held_by_instance, from_address, epoch`,
		id.TenantID, id.WorkerID).Scan(&instance, &from, &epoch)
	if err != nil {
		return workerconn.Holder{}, fmt.Errorf("count a takeover of worker %s/%s: %w", id.TenantID, id.WorkerID, err)
	}
	return workerconn.Holder{Instance: instance.String, FromAddress: from.String, Epoch: uint64(max(epoch, 0))}, nil //nolint:gosec // G115: clamped non-negative
}

func (r *workerConnectionRepository) Removed(ctx context.Context, id workerconn.Identity) (bool, error) {
	var removed bool
	err := r.exec.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM worker_removals WHERE tenant_id = $1 AND worker_id = $2)`,
		id.TenantID, id.WorkerID).Scan(&removed)
	if err != nil {
		return false, fmt.Errorf("read whether worker %s/%s was removed: %w", id.TenantID, id.WorkerID, err)
	}
	return removed, nil
}

func (r *workerConnectionRepository) Statuses(ctx context.Context) ([]workerconn.Status, time.Time, error) {
	rows, err := r.exec.QueryContext(ctx, `
		SELECT tenant_id, worker_id, held_by_instance IS NOT NULL AND valid_until > now(),
		       coalesce(held_by_instance, ''), connected_since, disconnected_since, coalesce(from_address, ''),
		       coalesce(version, ''), clock_offset_seconds, renewed_at, ready, coalesce(failed_check, ''), takeovers, checks
		  FROM worker_connections w
		 WHERE NOT EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = w.tenant_id AND r.worker_id = w.worker_id)
		 ORDER BY tenant_id, worker_id`)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("read the workers' leases: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var statuses []workerconn.Status
	at := map[workerconn.Identity]int{}
	for rows.Next() {
		var s workerconn.Status
		var connectedSince, disconnectedSince, renewedAt sql.NullTime
		var offset sql.NullFloat64
		var takeovers int64
		var checks []byte
		if err := rows.Scan(&s.TenantID, &s.WorkerID, &s.Connected, &s.Instance, &connectedSince, &disconnectedSince,
			&s.FromAddress, &s.Version, &offset, &renewedAt, &s.Ready, &s.FailedCheck, &takeovers, &checks); err != nil {
			return nil, time.Time{}, fmt.Errorf("read a worker's lease: %w", err)
		}
		if s.Checks, err = checksOf(checks); err != nil {
			return nil, time.Time{}, fmt.Errorf("read the checks of worker %s/%s: %w", s.TenantID, s.WorkerID, err)
		}
		s.ConnectedSince, s.DisconnectedSince, s.RenewedAt = connectedSince.Time, disconnectedSince.Time, renewedAt.Time
		s.ClockOffset = workerconn.ClockOffset{Seconds: offset.Float64, Known: offset.Valid}
		s.Takeovers = uint64(max(takeovers, 0)) //nolint:gosec // G115: clamped non-negative
		at[s.Identity] = len(statuses)
		statuses = append(statuses, s)
	}
	if err := rows.Err(); err != nil {
		return nil, time.Time{}, fmt.Errorf("read the workers' leases: %w", err)
	}
	if err := r.addRefusals(ctx, statuses, at); err != nil {
		return nil, time.Time{}, err
	}
	if err := r.addDisconnects(ctx, statuses, at); err != nil {
		return nil, time.Time{}, err
	}
	if err := r.addOfflineSpells(ctx, statuses, at); err != nil {
		return nil, time.Time{}, err
	}
	// The time is read after the leases, so no renewal they show is later
	// than it and no lease's age comes out negative.
	var dbNow time.Time
	if err := r.exec.QueryRowContext(ctx, `SELECT now()`).Scan(&dbNow); err != nil {
		return nil, time.Time{}, fmt.Errorf("read the database's time: %w", err)
	}
	return statuses, dbNow, nil
}

// addRefusals adds each worker's refusal counts, by rule, to its status.
func (r *workerConnectionRepository) addRefusals(ctx context.Context, statuses []workerconn.Status, at map[workerconn.Identity]int) error {
	return r.addCounts(ctx, "refusals", `SELECT tenant_id, worker_id, rule, total FROM worker_refusals`, at, func(i int, rule string, n uint64) {
		if statuses[i].Refusals == nil {
			statuses[i].Refusals = map[pkgmodel.WorkerRefusal]uint64{}
		}
		statuses[i].Refusals[pkgmodel.WorkerRefusal(rule)] = n
	})
}

// addDisconnects adds each worker's disconnect counts to its status.
func (r *workerConnectionRepository) addDisconnects(ctx context.Context, statuses []workerconn.Status, at map[workerconn.Identity]int) error {
	return r.addCounts(ctx, "disconnects", `SELECT tenant_id, worker_id, reason, total FROM worker_disconnects`, at, func(i int, reason string, n uint64) {
		if statuses[i].Disconnects == nil {
			statuses[i].Disconnects = map[workerconn.DisconnectReason]uint64{}
		}
		statuses[i].Disconnects[workerconn.DisconnectReason(reason)] = n
	})
}

// addCounts reads query, whose rows are a worker's tenant, its id, a key and
// a count, and hands add each count of a worker at lists, with that worker's
// index, its key and the count; what names the counts in an error.
func (r *workerConnectionRepository) addCounts(ctx context.Context, what, query string, at map[workerconn.Identity]int,
	add func(i int, key string, n uint64)) error {
	rows, err := r.exec.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("read the workers' %s: %w", what, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id workerconn.Identity
		var key string
		var total int64
		if err := rows.Scan(&id.TenantID, &id.WorkerID, &key, &total); err != nil {
			return fmt.Errorf("read a worker's %s: %w", what, err)
		}
		if i, ok := at[id]; ok {
			add(i, key, uint64(max(total, 0))) //nolint:gosec // G115: clamped non-negative
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the workers' %s: %w", what, err)
	}
	return nil
}

// addOfflineSpells adds each worker's stored offline-spell buckets to its
// status, in ascending bound order.
func (r *workerConnectionRepository) addOfflineSpells(ctx context.Context, statuses []workerconn.Status, at map[workerconn.Identity]int) error {
	rows, err := r.exec.QueryContext(ctx, `
		SELECT tenant_id, worker_id, upper_bound, spells, seconds FROM worker_offline_spells
		 ORDER BY tenant_id, worker_id, upper_bound`)
	if err != nil {
		return fmt.Errorf("read the workers' offline spells: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id workerconn.Identity
		var b workerconn.OfflineBucket
		var spells int64
		if err := rows.Scan(&id.TenantID, &id.WorkerID, &b.UpperBound, &spells, &b.Seconds); err != nil {
			return fmt.Errorf("read a worker's offline spells: %w", err)
		}
		i, ok := at[id]
		if !ok {
			continue
		}
		b.Spells = uint64(max(spells, 0)) //nolint:gosec // G115: clamped non-negative
		statuses[i].OfflineSpells = append(statuses[i].OfflineSpells, b)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the workers' offline spells: %w", err)
	}
	return nil
}
