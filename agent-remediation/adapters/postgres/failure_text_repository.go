package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
)

// FailureTextRepository is the Postgres-backed FailureTextRepository port:
// the failure text of the fix table's rows, stored in its trigger_payload,
// node_outcomes, verify_error and release_checks columns.
type FailureTextRepository struct {
	q Queryer
}

var _ repository.FailureTextRepository = (*FailureTextRepository)(nil)

// NewFailureTextRepository binds a repository to a Queryer: the *sqlx.Tx of a
// unit of work, whose transaction holds the row locks ListFailureText takes.
func NewFailureTextRepository(q Queryer) *FailureTextRepository {
	return &FailureTextRepository{q: q}
}

// noFixID is the id every fix id sorts after: a page with no After starts
// from it.
const noFixID = "00000000-0000-0000-0000-000000000000"

// failureTextRow is the persistence DTO of the failure-text columns of a fix
// row.
type failureTextRow struct {
	ID             string `db:"id"`
	ReleaseID      string `db:"release_id"`
	TriggerPayload []byte `db:"trigger_payload"`
	NodeOutcomes   []byte `db:"node_outcomes"`
	VerifyError    string `db:"verify_error"`
	ReleaseChecks  []byte `db:"release_checks"`
}

// ListFailureText returns the failure text of the rows filter selects, ordered
// by id, and locks them (FOR UPDATE) until the transaction ends.
func (r *FailureTextRepository) ListFailureText(ctx context.Context, filter repository.FailureTextFilter) ([]fix.FailureText, error) {
	after := filter.After
	if after == "" {
		after = noFixID
	}
	var rows []failureTextRow
	if err := r.q.SelectContext(ctx, &rows, `
		SELECT id, release_id, trigger_payload, node_outcomes, verify_error, release_checks
		  FROM fix
		 WHERE ($1 = '' OR release_id = $1) AND id > $2::uuid
		 ORDER BY id
		 LIMIT $3
		   FOR UPDATE`, filter.ReleaseID, after, limitArg(filter.Limit)); err != nil {
		return nil, fmt.Errorf("list the failure text of fixes: %w", err)
	}
	out := make([]fix.FailureText, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.toDomain())
	}
	return out, nil
}

// toDomain reads the row's failure text. A column it cannot read as the shape
// this component writes holds no text it knows of: a trigger payload with no
// nodes array has no trigger lines, and node outcomes and release checks are
// read as the fix repository reads them.
func (row failureTextRow) toDomain() fix.FailureText {
	t := fix.FailureText{
		FixID:        row.ID,
		ReleaseID:    row.ReleaseID,
		TriggerLines: triggerLines(row.TriggerPayload),
		Outcomes:     unmarshalNodeOutcomes(row.NodeOutcomes),
		VerifyError:  row.VerifyError,
	}
	for _, c := range unmarshalReleaseChecks(row.ReleaseChecks) {
		t.CheckErrors = append(t.CheckErrors, c.Error)
	}
	return t
}

// triggerLines reads the failure line of each node of a stored heal trigger:
// its error_excerpt and its unfixable.detail. A payload with no nodes array
// gives nil.
func triggerLines(payload []byte) []fix.TriggerLine {
	_, nodes, err := decodeTriggerNodes(payload)
	if err != nil || nodes == nil {
		return nil
	}
	lines := make([]fix.TriggerLine, len(nodes))
	for i, n := range nodes {
		lines[i] = fix.TriggerLine{
			NodeID:  stringField(n, "node_id"),
			Excerpt: stringField(n, "error_excerpt"),
		}
		var unfixable map[string]json.RawMessage
		if raw, ok := n["unfixable"]; ok && json.Unmarshal(raw, &unfixable) == nil {
			lines[i].UnfixableDetail = stringField(unfixable, "detail")
		}
	}
	return lines
}

// decodeTriggerNodes splits a stored heal trigger into its fields and the
// fields of each of its nodes. nodes is nil when the payload has no nodes key.
func decodeTriggerNodes(payload []byte) (fields map[string]json.RawMessage, nodes []map[string]json.RawMessage, err error) {
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, nil, fmt.Errorf("decode the trigger payload: %w", err)
	}
	raw, ok := fields["nodes"]
	if !ok {
		return fields, nil, nil
	}
	if err := json.Unmarshal(raw, &nodes); err != nil {
		return nil, nil, fmt.Errorf("decode the trigger payload's nodes: %w", err)
	}
	if nodes == nil {
		nodes = []map[string]json.RawMessage{}
	}
	return fields, nodes, nil
}

// stringField is the string m holds at key, "" when it holds none.
func stringField(m map[string]json.RawMessage, key string) string {
	var s string
	if raw, ok := m[key]; ok {
		_ = json.Unmarshal(raw, &s)
	}
	return s
}

// setStringField writes s at key, or removes key when s is empty and
// omitEmpty is set.
func setStringField(m map[string]json.RawMessage, key, s string, omitEmpty bool) error {
	if s == "" && omitEmpty {
		delete(m, key)
		return nil
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	m[key] = raw
	return nil
}

// SaveFailureText writes t over the failure text of its row. It reads the
// row's stored JSON again in the transaction and changes in it only the
// strings t holds, so every other field stays as stored.
func (r *FailureTextRepository) SaveFailureText(ctx context.Context, t fix.FailureText) error {
	var row failureTextRow
	err := r.q.GetContext(ctx, &row, `
		SELECT id, release_id, trigger_payload, node_outcomes, verify_error, release_checks
		  FROM fix WHERE id = $1 FOR UPDATE`, t.FixID)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("read the failure text of fix %s: %w", t.FixID, err)
	}
	payload, err := patchTriggerLines(row.TriggerPayload, t.TriggerLines)
	if err != nil {
		return fmt.Errorf("fix %s: %w", t.FixID, err)
	}
	outcomes, err := patchOutcomeReasons(row.NodeOutcomes, t.Outcomes)
	if err != nil {
		return fmt.Errorf("fix %s: %w", t.FixID, err)
	}
	checks, err := patchCheckErrors(row.ReleaseChecks, t.CheckErrors)
	if err != nil {
		return fmt.Errorf("fix %s: %w", t.FixID, err)
	}
	if _, err := r.q.ExecContext(ctx, `
		UPDATE fix SET trigger_payload = $2, node_outcomes = $3, verify_error = $4, release_checks = $5
		 WHERE id = $1`, t.FixID, payload, outcomes, t.VerifyError, checks); err != nil {
		return fmt.Errorf("save the failure text of fix %s: %w", t.FixID, err)
	}
	return nil
}

// patchTriggerLines writes each line over the node at its position in a stored
// heal trigger: error_excerpt (removed when empty) and, on a node that has an
// unfixable verdict, its detail. With no lines the payload is kept as it is.
func patchTriggerLines(payload []byte, lines []fix.TriggerLine) ([]byte, error) {
	if lines == nil {
		return payload, nil
	}
	fields, nodes, err := decodeTriggerNodes(payload)
	if err != nil {
		return nil, err
	}
	if len(nodes) != len(lines) {
		return nil, fmt.Errorf("the trigger payload has %d nodes, not %d", len(nodes), len(lines))
	}
	for i, line := range lines {
		n := nodes[i]
		if got := stringField(n, "node_id"); got != line.NodeID {
			return nil, fmt.Errorf("trigger node %d is %q, not %q", i, got, line.NodeID)
		}
		if err := setStringField(n, "error_excerpt", line.Excerpt, true); err != nil {
			return nil, err
		}
		var unfixable map[string]json.RawMessage
		if raw, ok := n["unfixable"]; ok && json.Unmarshal(raw, &unfixable) == nil && unfixable != nil {
			if err := setStringField(unfixable, "detail", line.UnfixableDetail, false); err != nil {
				return nil, err
			}
			if n["unfixable"], err = json.Marshal(unfixable); err != nil {
				return nil, err
			}
		}
	}
	if fields["nodes"], err = json.Marshal(nodes); err != nil {
		return nil, err
	}
	return json.Marshal(fields)
}

// patchOutcomeReasons writes the reason of each outcome in outcomes over the
// stored outcome of the same node (removed when empty, as the fix repository
// writes it), keeping its status, code and every other field.
func patchOutcomeReasons(stored []byte, outcomes map[string]fix.NodeOutcome) ([]byte, error) {
	if len(outcomes) == 0 {
		return stored, nil
	}
	var rows map[string]map[string]json.RawMessage
	if err := json.Unmarshal(stored, &rows); err != nil {
		return nil, fmt.Errorf("decode the node outcomes: %w", err)
	}
	for node, o := range outcomes {
		row, ok := rows[node]
		if !ok || row == nil {
			continue
		}
		if err := setStringField(row, "reason", o.Reason, true); err != nil {
			return nil, err
		}
	}
	return json.Marshal(rows)
}

// patchCheckErrors writes each error over the release check at its position,
// keeping every other field of the check.
func patchCheckErrors(stored []byte, errs []string) ([]byte, error) {
	var checks []map[string]json.RawMessage
	if err := json.Unmarshal(stored, &checks); err != nil {
		if len(errs) == 0 {
			return stored, nil
		}
		return nil, fmt.Errorf("decode the release checks: %w", err)
	}
	if len(checks) != len(errs) {
		return nil, fmt.Errorf("the row has %d release checks, not %d", len(checks), len(errs))
	}
	if len(errs) == 0 {
		return stored, nil
	}
	for i, e := range errs {
		if err := setStringField(checks[i], "error", e, false); err != nil {
			return nil, err
		}
	}
	return json.Marshal(checks)
}
