package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/flow"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/pgtext"
)

// RemediationRepository is the Postgres-backed RemediationRepository port. Bound
// to a transaction it is the repository of a step's commit; bound to the
// database it serves the claims, the lists and the retention delete.
type RemediationRepository struct {
	q Queryer
}

var _ repository.RemediationRepository = (*RemediationRepository)(nil)

// NewRemediationRepository binds a repository to a Queryer: a *sqlx.Tx for the
// write path of a unit of work, a *sqlx.DB for the calls that run on their own.
func NewRemediationRepository(q Queryer) *RemediationRepository {
	return &RemediationRepository{q: q}
}

// remediationRow is the persistence DTO of a remediation row. Its db tags live
// here so the domain type carries no storage annotations.
type remediationRow struct {
	ID               uuid.UUID      `db:"id"`
	TenantID         string         `db:"tenant_id"`
	ReleaseID        string         `db:"release_id"`
	Round            int            `db:"round"`
	Flow             string         `db:"flow"`
	Status           string         `db:"status"`
	TriggerPayload   []byte         `db:"trigger_payload"`
	TriggerMessageID string         `db:"trigger_message_id"`
	TriggerFields    []byte         `db:"trigger_fields"`
	CurrentTry       int            `db:"current_try"`
	LeaseOwner       sql.NullString `db:"lease_owner"`
	LeaseUntil       *time.Time     `db:"lease_until"`
	Failure          string         `db:"failure"`
	Failures         int            `db:"failures"`
	LastError        string         `db:"last_error"`
	CreatedAt        time.Time      `db:"created_at"`
	UpdatedAt        time.Time      `db:"updated_at"`
}

const remediationColumns = `id, tenant_id, release_id, round, flow, status, trigger_payload,
	trigger_message_id, trigger_fields, current_try, lease_owner, lease_until, failure, failures, last_error,
	created_at, updated_at`

func (row remediationRow) toDomain() (remediation.Remediation, error) {
	var fields map[string]string
	if err := json.Unmarshal(row.TriggerFields, &fields); err != nil {
		return remediation.Remediation{}, fmt.Errorf("decode trigger fields of remediation %s: %w", row.ID, err)
	}
	if len(fields) == 0 {
		fields = nil
	}
	return remediation.Remediation{
		ID:               row.ID,
		TenantID:         row.TenantID,
		ReleaseID:        row.ReleaseID,
		Round:            row.Round,
		Flow:             row.Flow,
		Status:           remediation.RemediationStatus(row.Status),
		TriggerPayload:   row.TriggerPayload,
		TriggerMessageID: row.TriggerMessageID,
		TriggerFields:    fields,
		CurrentTry:       row.CurrentTry,
		LeaseOwner:       row.LeaseOwner.String,
		LeaseUntil:       row.LeaseUntil,
		Failure:          row.Failure,
		Failures:         row.Failures,
		LastError:        row.LastError,
		CreatedAt:        row.CreatedAt,
		UpdatedAt:        row.UpdatedAt,
	}, nil
}

// tryRow is the persistence DTO of a remediation_try row.
type tryRow struct {
	RemediationID uuid.UUID `db:"remediation_id"`
	Try           int       `db:"try"`
	Status        string    `db:"status"`
	FileRevisions []byte    `db:"file_revisions"`
	DeadlineAt    time.Time `db:"deadline_at"`
	CreatedAt     time.Time `db:"created_at"`
	UpdatedAt     time.Time `db:"updated_at"`
}

const tryColumns = `remediation_id, try, status, file_revisions, deadline_at, created_at, updated_at`

func (row tryRow) toDomain() (remediation.Try, error) {
	var revisions map[string]string
	if err := json.Unmarshal(row.FileRevisions, &revisions); err != nil {
		return remediation.Try{}, fmt.Errorf("decode file revisions of try %d of remediation %s: %w", row.Try, row.RemediationID, err)
	}
	if len(revisions) == 0 {
		revisions = nil
	}
	return remediation.Try{
		RemediationID: row.RemediationID,
		Try:           row.Try,
		Status:        remediation.TryStatus(row.Status),
		FileRevisions: revisions,
		DeadlineAt:    row.DeadlineAt,
		CreatedAt:     row.CreatedAt,
		UpdatedAt:     row.UpdatedAt,
	}, nil
}

// clusterRow is the persistence DTO of a remediation_cluster row.
type clusterRow struct {
	RemediationID uuid.UUID      `db:"remediation_id"`
	Try           int            `db:"try"`
	Cluster       int            `db:"cluster"`
	Kind          string         `db:"kind"`
	TargetNodeID  string         `db:"target_node_id"`
	Members       pq.StringArray `db:"members"`
	TypeName      string         `db:"type_name"`
	Status        string         `db:"status"`
	Draft         int            `db:"draft"`
	Outcome       []byte         `db:"outcome"`
	UpdatedAt     time.Time      `db:"updated_at"`
}

const clusterColumns = `remediation_id, try, cluster, kind, target_node_id, members, type_name, status, draft, outcome, updated_at`

func (row clusterRow) toDomain() (remediation.Cluster, error) {
	var outcome *fix.NodeOutcome
	if len(row.Outcome) > 0 {
		var o nodeOutcomeRow
		if err := json.Unmarshal(row.Outcome, &o); err != nil {
			return remediation.Cluster{}, fmt.Errorf("decode outcome of cluster %d of remediation %s: %w", row.Cluster, row.RemediationID, err)
		}
		outcome = &fix.NodeOutcome{Status: fix.Status(o.Status), Reason: o.Reason, Code: model.HandoverReason(o.Code)}
	}
	var members []string
	if len(row.Members) > 0 {
		members = []string(row.Members)
	}
	return remediation.Cluster{
		RemediationID: row.RemediationID,
		Try:           row.Try,
		Cluster:       row.Cluster,
		Kind:          flow.ClusterKind(row.Kind),
		TargetNodeID:  row.TargetNodeID,
		Members:       members,
		TypeName:      row.TypeName,
		Status:        remediation.ClusterStatus(row.Status),
		Draft:         row.Draft,
		Outcome:       outcome,
		UpdatedAt:     row.UpdatedAt,
	}, nil
}

// findingRow is the persistence DTO of one element of a step's findings column.
type findingRow struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	File    string `json:"file,omitempty"`
	Line    int    `json:"line,omitempty"`
}

// stepRow is the persistence DTO of a remediation_step row.
type stepRow struct {
	ID            int64      `db:"id"`
	RemediationID uuid.UUID  `db:"remediation_id"`
	Try           int        `db:"try"`
	Cluster       int        `db:"cluster"`
	Step          string     `db:"step"`
	Kind          string     `db:"kind"`
	Draft         int        `db:"draft"`
	Status        string     `db:"status"`
	InputDigest   string     `db:"input_digest"`
	Output        []byte     `db:"output"`
	Findings      []byte     `db:"findings"`
	WaitingOn     []byte     `db:"waiting_on"`
	Model         string     `db:"model"`
	PromptVersion string     `db:"prompt_version"`
	TokensIn      int        `db:"tokens_in"`
	TokensOut     int        `db:"tokens_out"`
	CacheHit      bool       `db:"cache_hit"`
	FileRevision  string     `db:"file_revision"`
	Failures      int        `db:"failures"`
	LastError     string     `db:"last_error"`
	StartedAt     time.Time  `db:"started_at"`
	FinishedAt    *time.Time `db:"finished_at"`
}

const stepColumns = `id, remediation_id, try, cluster, step, kind, draft, status, input_digest, output, findings,
	waiting_on, model, prompt_version, tokens_in, tokens_out, cache_hit, file_revision, failures, last_error,
	started_at, finished_at`

func (row stepRow) toDomain() (remediation.StepRun, error) {
	var findings []findingRow
	if err := json.Unmarshal(row.Findings, &findings); err != nil {
		return remediation.StepRun{}, fmt.Errorf("decode findings of step %d: %w", row.ID, err)
	}
	var domainFindings []remediation.Finding
	for _, f := range findings {
		domainFindings = append(domainFindings, remediation.Finding{Code: f.Code, Message: f.Message, File: f.File, Line: f.Line})
	}
	var waitingOn []string
	if len(row.WaitingOn) > 0 {
		if err := json.Unmarshal(row.WaitingOn, &waitingOn); err != nil {
			return remediation.StepRun{}, fmt.Errorf("decode waiting_on of step %d: %w", row.ID, err)
		}
	}
	if len(waitingOn) == 0 {
		waitingOn = nil
	}
	return remediation.StepRun{
		ID:            row.ID,
		RemediationID: row.RemediationID,
		Try:           row.Try,
		Cluster:       row.Cluster,
		Step:          row.Step,
		Kind:          row.Kind,
		Draft:         row.Draft,
		Status:        remediation.StepStatus(row.Status),
		InputDigest:   row.InputDigest,
		Output:        row.Output,
		Findings:      domainFindings,
		WaitingOn:     waitingOn,
		Model:         row.Model,
		PromptVersion: row.PromptVersion,
		TokensIn:      row.TokensIn,
		TokensOut:     row.TokensOut,
		CacheHit:      row.CacheHit,
		FileRevision:  row.FileRevision,
		Failures:      row.Failures,
		LastError:     row.LastError,
		StartedAt:     row.StartedAt,
		FinishedAt:    row.FinishedAt,
	}, nil
}

// timeArg is a timestamp column value that defaults to the database clock: NULL
// for a zero time, which the statements COALESCE with now().
func timeArg(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// limitArg is a LIMIT value: NULL (no limit) when limit is not positive.
func limitArg(limit int) any {
	if limit <= 0 {
		return nil
	}
	return limit
}

// encodeStringMap encodes m as a JSON object; a nil or empty map is nil.
func encodeStringMap(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return nil, nil
	}
	return json.Marshal(m)
}

// jsonOr returns raw, or empty when raw holds nothing, so a NOT NULL JSONB
// column holds an empty document instead of SQL NULL.
func jsonOr(raw []byte, empty string) []byte {
	if len(raw) == 0 {
		return []byte(empty)
	}
	return raw
}

// Create inserts r on the natural key (tenant, release, round). A remediation
// that exists for the key is left untouched and created is false.
func (r *RemediationRepository) Create(ctx context.Context, rem remediation.Remediation) (bool, error) {
	if rem.ID == uuid.Nil {
		return false, errors.New("create remediation: the id is unset")
	}
	fields, err := encodeStringMap(rem.TriggerFields)
	if err != nil {
		return false, fmt.Errorf("encode trigger fields: %w", err)
	}
	var leaseOwner any
	if rem.LeaseOwner != "" {
		leaseOwner = rem.LeaseOwner
	}
	var leaseUntil any
	if rem.LeaseUntil != nil {
		leaseUntil = *rem.LeaseUntil
	}
	res, err := r.q.ExecContext(ctx, `
		INSERT INTO remediation
			(id, tenant_id, release_id, round, flow, status, trigger_payload,
			 trigger_message_id, trigger_fields, current_try, lease_owner, lease_until, failure,
			 failures, last_error, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
		        COALESCE($16::timestamptz, now()), COALESCE($17::timestamptz, now()))
		ON CONFLICT (tenant_id, release_id, round) DO NOTHING`,
		rem.ID, rem.TenantID, rem.ReleaseID, rem.Round, rem.Flow, rem.Status, jsonOr(rem.TriggerPayload, "{}"),
		rem.TriggerMessageID, jsonOr(fields, "{}"), rem.CurrentTry, leaseOwner, leaseUntil, rem.Failure,
		rem.Failures, rem.LastError, timeArg(rem.CreatedAt), timeArg(rem.UpdatedAt))
	if err != nil {
		return false, fmt.Errorf("create remediation: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("create remediation: rows affected: %w", err)
	}
	return n > 0, nil
}

// FindByRelease returns the remediation of one tenant, release and round.
func (r *RemediationRepository) FindByRelease(ctx context.Context, tenantID, releaseID string, round int) (remediation.Remediation, bool, error) {
	var row remediationRow
	err := r.q.GetContext(ctx, &row, `SELECT `+remediationColumns+`
		FROM remediation WHERE tenant_id=$1 AND release_id=$2 AND round=$3`,
		tenantID, releaseID, round)
	if errors.Is(err, sql.ErrNoRows) {
		return remediation.Remediation{}, false, nil
	}
	if err != nil {
		return remediation.Remediation{}, false, fmt.Errorf("find remediation by release: %w", err)
	}
	rem, err := row.toDomain()
	if err != nil {
		return remediation.Remediation{}, false, err
	}
	return rem, true, nil
}

// LockByRelease locks the remediation row of the key with SELECT … FOR UPDATE
// on the unit of work's transaction, which holds the lock until it ends, and
// reads the remediation as Load does. A second transaction's lock of the row
// waits for the first to end and then reads the row as it committed.
func (r *RemediationRepository) LockByRelease(ctx context.Context, tenantID, releaseID string, round int) (remediation.Snapshot, bool, error) {
	var id uuid.UUID
	err := r.q.GetContext(ctx, &id, `SELECT id FROM remediation
		WHERE tenant_id=$1 AND release_id=$2 AND round=$3 FOR UPDATE`,
		tenantID, releaseID, round)
	if errors.Is(err, sql.ErrNoRows) {
		return remediation.Snapshot{}, false, nil
	}
	if err != nil {
		return remediation.Snapshot{}, false, fmt.Errorf("lock remediation by release: %w", err)
	}
	snap, err := r.snapshot(ctx, id)
	if err != nil {
		return remediation.Snapshot{}, false, err
	}
	return snap, true, nil
}

// HasLaterRound reports whether the tenant's release has a remediation of a
// round after round.
func (r *RemediationRepository) HasLaterRound(ctx context.Context, tenantID, releaseID string, round int) (bool, error) {
	var later bool
	if err := r.q.GetContext(ctx, &later, `SELECT EXISTS (SELECT 1 FROM remediation
		WHERE tenant_id=$1 AND release_id=$2 AND round > $3)`,
		tenantID, releaseID, round); err != nil {
		return false, fmt.Errorf("look for a later round: %w", err)
	}
	return later, nil
}

// Get returns a read-only snapshot of the remediation with its current try,
// and that try's clusters and steps. The reads are separate statements that
// take no lock, so a Get is consistent only while no one else writes the
// remediation: the holder of its lease can rely on it, a caller without the
// lease (ListVerifying's snapshots) may read a torn state and acts only after
// it Claims the remediation and Gets it again.
func (r *RemediationRepository) Get(ctx context.Context, id uuid.UUID) (remediation.Snapshot, error) {
	return r.snapshot(ctx, id)
}

// Load returns the remediation as Get does, for a write: it runs on the unit of
// work's transaction after Hold, whose UPDATE holds the remediation's row lock
// until the transaction ends.
func (r *RemediationRepository) Load(ctx context.Context, id uuid.UUID) (remediation.Snapshot, error) {
	return r.snapshot(ctx, id)
}

// snapshot reads the remediation with its current try, and that try's clusters
// and steps. It errors when current_try names a try that has no row.
func (r *RemediationRepository) snapshot(ctx context.Context, id uuid.UUID) (remediation.Snapshot, error) {
	var row remediationRow
	err := r.q.GetContext(ctx, &row, `SELECT `+remediationColumns+` FROM remediation WHERE id=$1`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return remediation.Snapshot{}, repository.ErrRemediationNotFound
	}
	if err != nil {
		return remediation.Snapshot{}, fmt.Errorf("load remediation: %w", err)
	}
	rem, err := row.toDomain()
	if err != nil {
		return remediation.Snapshot{}, err
	}
	snap := remediation.Snapshot{Remediation: rem}
	if rem.CurrentTry == 0 {
		return snap, nil
	}

	var try tryRow
	err = r.q.GetContext(ctx, &try, `SELECT `+tryColumns+` FROM remediation_try WHERE remediation_id=$1 AND try=$2`,
		id, rem.CurrentTry)
	if errors.Is(err, sql.ErrNoRows) {
		return remediation.Snapshot{}, fmt.Errorf("load remediation %s: current try %d has no row", id, rem.CurrentTry)
	}
	if err != nil {
		return remediation.Snapshot{}, fmt.Errorf("load remediation try: %w", err)
	}
	domainTry, err := try.toDomain()
	if err != nil {
		return remediation.Snapshot{}, err
	}
	snap.Try = &domainTry

	var clusters []clusterRow
	if err := r.q.SelectContext(ctx, &clusters, `SELECT `+clusterColumns+`
		FROM remediation_cluster WHERE remediation_id=$1 AND try=$2 ORDER BY cluster`, id, rem.CurrentTry); err != nil {
		return remediation.Snapshot{}, fmt.Errorf("load remediation clusters: %w", err)
	}
	for _, c := range clusters {
		domainCluster, err := c.toDomain()
		if err != nil {
			return remediation.Snapshot{}, err
		}
		snap.Clusters = append(snap.Clusters, domainCluster)
	}

	var steps []stepRow
	if err := r.q.SelectContext(ctx, &steps, `SELECT `+stepColumns+`
		FROM remediation_step WHERE remediation_id=$1 AND try=$2 ORDER BY id`, id, rem.CurrentTry); err != nil {
		return remediation.Snapshot{}, fmt.Errorf("load remediation steps: %w", err)
	}
	for _, s := range steps {
		domainStep, err := s.toDomain()
		if err != nil {
			return remediation.Snapshot{}, err
		}
		snap.Steps = append(snap.Steps, domainStep)
	}
	return snap, nil
}

// earlierContextStepsStatement reads the step rows ListContextOfEarlierTries
// returns: the done context rows of the earlier tries' clusters that have a
// member among the nodes.
const earlierContextStepsStatement = `SELECT ` + stepColumns + `
	FROM remediation_step s
	WHERE s.remediation_id = $1 AND s.try < $2 AND s.kind = $4 AND s.status = $5
	  AND EXISTS (SELECT 1 FROM remediation_cluster c
	               WHERE c.remediation_id = s.remediation_id AND c.try = s.try AND c.cluster = s.cluster
	                 AND c.members && $3::text[])
	ORDER BY s.id`

// ListContextOfEarlierTries returns one snapshot per try of the remediation
// before try before, newest first, each with its clusters that have a member
// among nodes (ordered by cluster) and their done context rows (ordered by
// id). It reads the tries, those clusters and those steps in one statement
// each, on the unit of work's transaction.
func (r *RemediationRepository) ListContextOfEarlierTries(ctx context.Context, id uuid.UUID, before int, nodes []string) ([]remediation.Snapshot, error) {
	if len(nodes) == 0 || before <= 1 {
		return nil, nil
	}
	var tries []tryRow
	if err := r.q.SelectContext(ctx, &tries, `SELECT `+tryColumns+`
		FROM remediation_try WHERE remediation_id = $1 AND try < $2 ORDER BY try DESC`, id, before); err != nil {
		return nil, fmt.Errorf("list the tries of remediation %s before try %d: %w", id, before, err)
	}
	var clusters []clusterRow
	if err := r.q.SelectContext(ctx, &clusters, `SELECT `+clusterColumns+`
		FROM remediation_cluster WHERE remediation_id = $1 AND try < $2 AND members && $3::text[]
		ORDER BY try, cluster`, id, before, pq.Array(nodes)); err != nil {
		return nil, fmt.Errorf("list the clusters of remediation %s before try %d: %w", id, before, err)
	}
	var steps []stepRow
	if err := r.q.SelectContext(ctx, &steps, earlierContextStepsStatement, id, before, pq.Array(nodes),
		remediation.KindContext, string(remediation.StepDone)); err != nil {
		return nil, fmt.Errorf("list the context rows of remediation %s before try %d: %w", id, before, err)
	}

	clustersOf := map[int][]remediation.Cluster{}
	for _, row := range clusters {
		c, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		clustersOf[c.Try] = append(clustersOf[c.Try], c)
	}
	stepsOf := map[int][]remediation.StepRun{}
	for _, row := range steps {
		st, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		stepsOf[st.Try] = append(stepsOf[st.Try], st)
	}
	out := make([]remediation.Snapshot, 0, len(tries))
	for _, row := range tries {
		t, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		out = append(out, remediation.Snapshot{Try: &t, Clusters: clustersOf[t.Try], Steps: stepsOf[t.Try]})
	}
	return out, nil
}

// triesStepsStatement reads the step rows ListTriesOfRelease returns: the rows
// StepRun.ShownToLaterTries names, which are a done flow-level check row or a
// done pre-flight row of a cluster.
const triesStepsStatement = `SELECT ` + stepColumns + `
	FROM remediation_step
	WHERE remediation_id = ANY($1::uuid[]) AND status = $2
	  AND ((cluster = $3 AND kind = $4) OR (cluster <> $3 AND kind = $5 AND step = $6))
	ORDER BY id`

// ListTriesOfRelease returns one snapshot per try of every remediation of the
// tenant's release, by round then try, each with that try's clusters (ordered
// by cluster) and the step rows a later try reads back (ordered by id). It
// reads the remediations, then the tries, clusters and those steps of all of
// them in one statement each, which the tables' keys, led by remediation_id,
// serve.
func (r *RemediationRepository) ListTriesOfRelease(ctx context.Context, tenantID, releaseID string) ([]remediation.Snapshot, error) {
	var rems []remediationRow
	if err := r.q.SelectContext(ctx, &rems, `SELECT `+remediationColumns+`
		FROM remediation WHERE tenant_id=$1 AND release_id=$2 ORDER BY round`, tenantID, releaseID); err != nil {
		return nil, fmt.Errorf("list the remediations of release %s: %w", releaseID, err)
	}
	if len(rems) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(rems))
	for _, row := range rems {
		ids = append(ids, row.ID.String())
	}

	var tries []tryRow
	if err := r.q.SelectContext(ctx, &tries, `SELECT `+tryColumns+`
		FROM remediation_try WHERE remediation_id = ANY($1::uuid[]) ORDER BY remediation_id, try`, pq.Array(ids)); err != nil {
		return nil, fmt.Errorf("list the tries of release %s: %w", releaseID, err)
	}
	var clusters []clusterRow
	if err := r.q.SelectContext(ctx, &clusters, `SELECT `+clusterColumns+`
		FROM remediation_cluster WHERE remediation_id = ANY($1::uuid[]) ORDER BY remediation_id, try, cluster`, pq.Array(ids)); err != nil {
		return nil, fmt.Errorf("list the clusters of release %s: %w", releaseID, err)
	}
	var steps []stepRow
	if err := r.q.SelectContext(ctx, &steps, triesStepsStatement, pq.Array(ids), string(remediation.StepDone),
		remediation.FlowCluster, remediation.KindCheck, remediation.KindRunner, remediation.StepPreflight); err != nil {
		return nil, fmt.Errorf("list the steps of release %s: %w", releaseID, err)
	}

	type key struct {
		id  uuid.UUID
		try int
	}
	clustersOf := map[key][]remediation.Cluster{}
	for _, row := range clusters {
		c, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		k := key{c.RemediationID, c.Try}
		clustersOf[k] = append(clustersOf[k], c)
	}
	stepsOf := map[key][]remediation.StepRun{}
	for _, row := range steps {
		st, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		k := key{st.RemediationID, st.Try}
		stepsOf[k] = append(stepsOf[k], st)
	}
	triesOf := map[uuid.UUID][]remediation.Try{}
	for _, row := range tries {
		t, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		triesOf[t.RemediationID] = append(triesOf[t.RemediationID], t)
	}

	var out []remediation.Snapshot
	for _, row := range rems {
		rem, err := row.toDomain()
		if err != nil {
			return nil, err
		}
		for _, t := range triesOf[rem.ID] {
			k := key{rem.ID, t.Try}
			out = append(out, remediation.Snapshot{Remediation: rem, Try: &t, Clusters: clustersOf[k], Steps: stepsOf[k]})
		}
	}
	return out, nil
}

// claimNextStatement leases the oldest claimable running remediation in one
// statement. The inner SELECT locks the row and skips rows another claim holds,
// so concurrent callers take different rows, and the UPDATE needs no
// surrounding transaction. A remediation whose current try is verifying is
// left to the gate poller, and one whose current try waits for check approval
// is left alone until a person's answer is recorded on the try's fix row.
const claimNextStatement = `
	UPDATE remediation SET lease_owner = $1, lease_until = $2
	 WHERE id = (SELECT r.id FROM remediation r
	              WHERE r.status = 'running'
	                AND (r.lease_until IS NULL OR r.lease_until < $3)
	                AND NOT EXISTS (SELECT 1 FROM remediation_try t
	                                 WHERE t.remediation_id = r.id AND t.try = r.current_try
	                                   AND (t.status = 'verifying'
	                                        OR (t.status = 'awaiting_approval'
	                                            AND NOT EXISTS (SELECT 1 FROM fix f
	                                                             WHERE f.release_id = r.release_id AND f.round = r.round
	                                                               AND f.try = t.try AND f.check_approval IS NOT NULL))))
	              ORDER BY r.created_at, r.id
	                FOR UPDATE OF r SKIP LOCKED
	              LIMIT 1)
	RETURNING id`

// ClaimNext leases the oldest claimable running remediation until now+lease.
func (r *RemediationRepository) ClaimNext(ctx context.Context, owner string, now time.Time, lease time.Duration) (uuid.UUID, bool, error) {
	var id uuid.UUID
	err := r.q.GetContext(ctx, &id, claimNextStatement, owner, now.Add(lease), now)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("claim next remediation: %w", err)
	}
	return id, true, nil
}

// Claim leases one running remediation whose lease is free or ended before now.
// The WHERE clause is the whole check: a concurrent claim holds the row lock,
// and once it commits this statement re-reads the row and matches nothing.
func (r *RemediationRepository) Claim(ctx context.Context, id uuid.UUID, owner string, now time.Time, lease time.Duration) (bool, error) {
	res, err := r.q.ExecContext(ctx, `
		UPDATE remediation SET lease_owner = $2, lease_until = $3
		 WHERE id = $1 AND status = 'running' AND (lease_until IS NULL OR lease_until < $4)`,
		id, owner, now.Add(lease), now)
	if err != nil {
		return false, fmt.Errorf("claim remediation: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("claim remediation: rows affected: %w", err)
	}
	return n > 0, nil
}

// Hold extends owner's unexpired lease to now+lease, or returns ErrLeaseLost.
func (r *RemediationRepository) Hold(ctx context.Context, id uuid.UUID, owner string, now time.Time, lease time.Duration) error {
	res, err := r.q.ExecContext(ctx, `
		UPDATE remediation SET lease_until = $3, updated_at = now()
		 WHERE id = $1 AND lease_owner = $2 AND lease_until >= $4`,
		id, owner, now.Add(lease), now)
	if err != nil {
		return fmt.Errorf("hold remediation lease: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("hold remediation lease: rows affected: %w", err)
	}
	if n == 0 {
		return repository.ErrLeaseLost
	}
	return nil
}

// ReleaseLease frees the lease when owner holds it.
func (r *RemediationRepository) ReleaseLease(ctx context.Context, id uuid.UUID, owner string) error {
	if _, err := r.q.ExecContext(ctx, `
		UPDATE remediation SET lease_owner = NULL, lease_until = NULL
		 WHERE id = $1 AND lease_owner = $2`, id, owner); err != nil {
		return fmt.Errorf("release remediation lease: %w", err)
	}
	return nil
}

// SaveRemediation writes the run's own columns and leaves its lease, failures
// and last error alone.
func (r *RemediationRepository) SaveRemediation(ctx context.Context, rem remediation.Remediation) error {
	fields, err := encodeStringMap(rem.TriggerFields)
	if err != nil {
		return fmt.Errorf("encode trigger fields: %w", err)
	}
	res, err := r.q.ExecContext(ctx, `
		UPDATE remediation
		   SET flow = $2, status = $3, trigger_payload = $4, trigger_message_id = $5,
		       trigger_fields = $6, current_try = $7, failure = $8,
		       updated_at = COALESCE($9::timestamptz, now())
		 WHERE id = $1`,
		rem.ID, rem.Flow, rem.Status, jsonOr(rem.TriggerPayload, "{}"), rem.TriggerMessageID,
		jsonOr(fields, "{}"), rem.CurrentTry, rem.Failure, timeArg(rem.UpdatedAt))
	if err != nil {
		return fmt.Errorf("save remediation: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("save remediation: rows affected: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("save remediation %s: %w", rem.ID, repository.ErrRemediationNotFound)
	}
	return nil
}

// CountFailure raises the remediation's failures by one and records lastError
// as its last error.
func (r *RemediationRepository) CountFailure(ctx context.Context, id uuid.UUID, lastError string) error {
	return r.setFailures(ctx, "count remediation failure", id, `
		UPDATE remediation SET failures = failures + 1, last_error = $2
		 WHERE id = $1`, lastError)
}

// ClearFailures sets the remediation's failures to zero and its last error to
// empty.
func (r *RemediationRepository) ClearFailures(ctx context.Context, id uuid.UUID) error {
	return r.setFailures(ctx, "clear remediation failures", id, `
		UPDATE remediation SET failures = 0, last_error = ''
		 WHERE id = $1`)
}

// setFailures runs statement, an UPDATE of one remediation's failures whose
// first argument is the id, and maps a row it did not find to
// ErrRemediationNotFound.
func (r *RemediationRepository) setFailures(ctx context.Context, what string, id uuid.UUID, statement string, args ...any) error {
	res, err := r.q.ExecContext(ctx, statement, append([]any{id}, args...)...)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s: rows affected: %w", what, err)
	}
	if n == 0 {
		return fmt.Errorf("%s %s: %w", what, id, repository.ErrRemediationNotFound)
	}
	return nil
}

// SaveTry inserts the try or updates it on (remediation, try).
func (r *RemediationRepository) SaveTry(ctx context.Context, t remediation.Try) error {
	revisions, err := encodeStringMap(t.FileRevisions)
	if err != nil {
		return fmt.Errorf("encode file revisions: %w", err)
	}
	if _, err := r.q.ExecContext(ctx, `
		INSERT INTO remediation_try (remediation_id, try, status, file_revisions, deadline_at, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5, COALESCE($6::timestamptz, now()), COALESCE($7::timestamptz, now()))
		ON CONFLICT (remediation_id, try) DO UPDATE SET
			status         = EXCLUDED.status,
			file_revisions = EXCLUDED.file_revisions,
			deadline_at    = EXCLUDED.deadline_at,
			updated_at     = EXCLUDED.updated_at`,
		t.RemediationID, t.Try, t.Status, jsonOr(revisions, "{}"), t.DeadlineAt,
		timeArg(t.CreatedAt), timeArg(t.UpdatedAt)); err != nil {
		return fmt.Errorf("save remediation try: %w", err)
	}
	return nil
}

// SaveCluster inserts the cluster or updates it on (remediation, try, cluster).
func (r *RemediationRepository) SaveCluster(ctx context.Context, c remediation.Cluster) error {
	var outcome any
	if c.Outcome != nil {
		raw, err := json.Marshal(nodeOutcomeRow{Status: string(c.Outcome.Status), Reason: c.Outcome.Reason, Code: string(c.Outcome.Code)})
		if err != nil {
			return fmt.Errorf("encode cluster outcome: %w", err)
		}
		outcome = raw
	}
	if _, err := r.q.ExecContext(ctx, `
		INSERT INTO remediation_cluster
			(remediation_id, try, cluster, kind, target_node_id, members, type_name, status, draft, outcome, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, COALESCE($11::timestamptz, now()))
		ON CONFLICT (remediation_id, try, cluster) DO UPDATE SET
			kind           = EXCLUDED.kind,
			target_node_id = EXCLUDED.target_node_id,
			members        = EXCLUDED.members,
			type_name      = EXCLUDED.type_name,
			status         = EXCLUDED.status,
			draft          = EXCLUDED.draft,
			outcome        = EXCLUDED.outcome,
			updated_at     = EXCLUDED.updated_at`,
		c.RemediationID, c.Try, c.Cluster, c.Kind, c.TargetNodeID, textArray(c.Members), c.TypeName,
		c.Status, c.Draft, outcome, timeArg(c.UpdatedAt)); err != nil {
		return fmt.Errorf("save remediation cluster: %w", err)
	}
	return nil
}

// SaveStep inserts the step run or updates it on its unique key, keeping the
// id the first insert assigned. A NUL character in the output, the findings or
// the waited-on run ids is stored as the replacement character, since a jsonb
// column refuses it.
func (r *RemediationRepository) SaveStep(ctx context.Context, s remediation.StepRun) error {
	rows := make([]findingRow, 0, len(s.Findings))
	for _, f := range s.Findings {
		rows = append(rows, findingRow{Code: f.Code, Message: f.Message, File: f.File, Line: f.Line})
	}
	findings, err := json.Marshal(rows)
	if err != nil {
		return fmt.Errorf("encode findings: %w", err)
	}
	findings = pgtext.JSON(findings)
	var output any
	if len(s.Output) > 0 {
		output = pgtext.JSON(s.Output)
	}
	var waitingOn any
	if len(s.WaitingOn) > 0 {
		raw, err := json.Marshal(s.WaitingOn)
		if err != nil {
			return fmt.Errorf("encode waiting_on: %w", err)
		}
		waitingOn = pgtext.JSON(raw)
	}
	var finishedAt any
	if s.FinishedAt != nil {
		finishedAt = *s.FinishedAt
	}
	if _, err := r.q.ExecContext(ctx, `
		INSERT INTO remediation_step
			(remediation_id, try, cluster, step, kind, draft, status, input_digest, output, findings,
			 waiting_on, model, prompt_version, tokens_in, tokens_out, cache_hit, file_revision,
			 failures, last_error, started_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,
		        COALESCE($20::timestamptz, now()), $21)
		ON CONFLICT (remediation_id, try, cluster, step, draft) DO UPDATE SET
			kind           = EXCLUDED.kind,
			status         = EXCLUDED.status,
			input_digest   = EXCLUDED.input_digest,
			output         = EXCLUDED.output,
			findings       = EXCLUDED.findings,
			waiting_on     = EXCLUDED.waiting_on,
			model          = EXCLUDED.model,
			prompt_version = EXCLUDED.prompt_version,
			tokens_in      = EXCLUDED.tokens_in,
			tokens_out     = EXCLUDED.tokens_out,
			cache_hit      = EXCLUDED.cache_hit,
			file_revision  = EXCLUDED.file_revision,
			failures       = EXCLUDED.failures,
			last_error     = EXCLUDED.last_error,
			started_at     = EXCLUDED.started_at,
			finished_at    = EXCLUDED.finished_at`,
		s.RemediationID, s.Try, s.Cluster, s.Step, s.Kind, s.Draft, s.Status, s.InputDigest, output, findings,
		waitingOn, s.Model, s.PromptVersion, s.TokensIn, s.TokensOut, s.CacheHit, s.FileRevision,
		s.Failures, s.LastError, timeArg(s.StartedAt), finishedAt); err != nil {
		return fmt.Errorf("save remediation step: %w", err)
	}
	return nil
}

// ListVerifying returns the running remediations whose current try is
// verifying, oldest first, each loaded with its current try.
func (r *RemediationRepository) ListVerifying(ctx context.Context, limit int) ([]remediation.Snapshot, error) {
	var ids []uuid.UUID
	if err := r.q.SelectContext(ctx, &ids, `
		SELECT r.id FROM remediation r
		  JOIN remediation_try t ON t.remediation_id = r.id AND t.try = r.current_try
		 WHERE r.status = 'running' AND t.status = 'verifying'
		 ORDER BY r.created_at, r.id
		 LIMIT $1`, limitArg(limit)); err != nil {
		return nil, fmt.Errorf("list verifying remediations: %w", err)
	}
	snaps := make([]remediation.Snapshot, 0, len(ids))
	for _, id := range ids {
		snap, err := r.Get(ctx, id)
		if errors.Is(err, repository.ErrRemediationNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		snaps = append(snaps, snap)
	}
	return snaps, nil
}

// ListPastDeadline returns the running remediations whose current try is still
// drafting or checking past its deadline, oldest deadline first.
func (r *RemediationRepository) ListPastDeadline(ctx context.Context, now time.Time, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	if err := r.q.SelectContext(ctx, &ids, `
		SELECT r.id FROM remediation r
		  JOIN remediation_try t ON t.remediation_id = r.id AND t.try = r.current_try
		 WHERE r.status = 'running' AND t.status IN ('drafting','checking')
		   AND t.deadline_at < $1
		 ORDER BY t.deadline_at, r.id
		 LIMIT $2`, now, limitArg(limit)); err != nil {
		return nil, fmt.Errorf("list remediations past their deadline: %w", err)
	}
	return ids, nil
}

// ListFailingSteps returns the running remediations that failed at least
// minFailures times themselves, or whose current try has a step that has not
// finished and has failed at least minFailures times, oldest first.
func (r *RemediationRepository) ListFailingSteps(ctx context.Context, minFailures, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	if err := r.q.SelectContext(ctx, &ids, `
		SELECT r.id FROM remediation r
		 WHERE r.status = 'running'
		   AND (r.failures >= $1
		        OR EXISTS (SELECT 1 FROM remediation_step s
		                    WHERE s.remediation_id = r.id AND s.try = r.current_try
		                      AND s.status <> 'done' AND s.failures >= $1))
		 ORDER BY r.created_at, r.id
		 LIMIT $2`, minFailures, limitArg(limit)); err != nil {
		return nil, fmt.Errorf("list remediations with failing steps: %w", err)
	}
	return ids, nil
}

// DeleteFinishedOlderThan deletes at most limit finished remediations last
// updated more than retention ago, oldest first, with the database's clock. The
// foreign keys delete their tries, clusters and steps and clear the
// remediation_id of their fixes.
func (r *RemediationRepository) DeleteFinishedOlderThan(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	return r.deleteFinished(ctx, `updated_at < now() - make_interval(secs => $2)`, `updated_at, id`, limitArg(limit), retention.Seconds())
}

// deleteFinished deletes at most limit ($1) finished remediations that the condition
// where selects, in the order orderBy, and returns how many it deleted. where and
// orderBy are constants of this file; where's own arguments are $2 onwards.
// The foreign keys delete their tries, clusters and steps and clear the
// remediation_id of their fixes.
func (r *RemediationRepository) deleteFinished(ctx context.Context, where, orderBy string, limit any, args ...any) (int64, error) {
	res, err := r.q.ExecContext(ctx, `
		DELETE FROM remediation WHERE id IN (
			SELECT id FROM remediation
			 WHERE status IN ('done','system_failure')
			   AND `+where+`
			 ORDER BY `+orderBy+`
			 LIMIT $1)`, append([]any{limit}, args...)...)
	if err != nil {
		return 0, fmt.Errorf("delete finished remediations: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete finished remediations: rows affected: %w", err)
	}
	return n, nil
}

// ofTenantRelease selects the remediations of tenant $2, and of release $3
// when $3 is not empty.
const ofTenantRelease = `tenant_id = $2 AND ($3 = '' OR release_id = $3)`

// FindRunning returns the oldest running remediation of the tenant, of its
// release releaseID when that is not empty.
func (r *RemediationRepository) FindRunning(ctx context.Context, tenantID, releaseID string) (remediation.Remediation, bool, error) {
	var row remediationRow
	err := r.q.GetContext(ctx, &row, `SELECT `+remediationColumns+` FROM remediation
		 WHERE status = $1 AND tenant_id = $2 AND ($3 = '' OR release_id = $3)
		 ORDER BY created_at, id LIMIT 1`, remediation.StatusRunning, tenantID, releaseID)
	if errors.Is(err, sql.ErrNoRows) {
		return remediation.Remediation{}, false, nil
	}
	if err != nil {
		return remediation.Remediation{}, false, fmt.Errorf("find a running remediation: %w", err)
	}
	rem, err := row.toDomain()
	if err != nil {
		return remediation.Remediation{}, false, err
	}
	return rem, true, nil
}

// CountFinished counts the done and system_failure remediations of the
// tenant, of its release releaseID when that is not empty.
func (r *RemediationRepository) CountFinished(ctx context.Context, tenantID, releaseID string) (int64, error) {
	var n int64
	err := r.q.GetContext(ctx, &n, `SELECT count(*) FROM remediation
		 WHERE status IN ('done','system_failure') AND tenant_id = $1 AND ($2 = '' OR release_id = $2)`, tenantID, releaseID)
	if err != nil {
		return 0, fmt.Errorf("count finished remediations: %w", err)
	}
	return n, nil
}

// DeleteFinished deletes at most limit finished remediations of the tenant, of
// its release releaseID when that is not empty, oldest first, as
// DeleteFinishedOlderThan deletes them.
func (r *RemediationRepository) DeleteFinished(ctx context.Context, tenantID, releaseID string, limit int) (int64, error) {
	return r.deleteFinished(ctx, ofTenantRelease, `created_at, id`, limitArg(limit), tenantID, releaseID)
}
