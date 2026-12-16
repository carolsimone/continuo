package memory

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
)

// failureTextRepository is the in-memory repository.FailureTextRepository.
// A unit of work holds the store's lock until it ends, which stands for the
// row locks ListFailureText takes in Postgres. No code of agent-remediation
// writes a heal trigger on a fix row, so a row of this store keeps none: its
// failure text has no trigger lines. A row in Postgres may hold one, and the
// Postgres tests cover it.
type failureTextRepository struct {
	gate gate
}

var _ repository.FailureTextRepository = (*failureTextRepository)(nil)

// ListFailureText returns the failure text of the rows filter selects, ordered
// by id. A row's id is a lowercase UUID string, so the string order is the
// order Postgres gives its uuid column.
func (r *failureTextRepository) ListFailureText(_ context.Context, filter repository.FailureTextFilter) ([]fix.FailureText, error) {
	var out []fix.FailureText
	err := r.gate(func(d *data) error {
		rows := slices.Clone(d.fixes)
		sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
		for _, row := range rows {
			if filter.ReleaseID != "" && row.p.ReleaseID != filter.ReleaseID {
				continue
			}
			if filter.After != "" && row.id <= filter.After {
				continue
			}
			if filter.Limit > 0 && len(out) == filter.Limit {
				break
			}
			out = append(out, row.failureText())
		}
		return nil
	})
	return out, err
}

// failureText is the row's failure text, as copies.
func (row *fixRow) failureText() fix.FailureText {
	var checkErrors []string
	if len(row.p.ReleaseChecks) > 0 {
		checkErrors = make([]string, len(row.p.ReleaseChecks))
		for i, c := range row.p.ReleaseChecks {
			checkErrors[i] = c.Error
		}
	}
	var outcomes map[string]fix.NodeOutcome
	if len(row.p.NodeOutcomes) > 0 {
		outcomes = make(map[string]fix.NodeOutcome, len(row.p.NodeOutcomes))
		for node, o := range row.p.NodeOutcomes {
			outcomes[node] = o
		}
	}
	return fix.FailureText{
		FixID:       row.id,
		ReleaseID:   row.p.ReleaseID,
		Outcomes:    outcomes,
		VerifyError: row.verifyError,
		CheckErrors: checkErrors,
	}
}

// SaveFailureText writes t over the row's failure text: each outcome's
// message, the verify error and each release check's error, matched by
// position. Trigger lines are refused, since the row stores no heal trigger.
func (r *failureTextRepository) SaveFailureText(_ context.Context, t fix.FailureText) error {
	return r.gate(func(d *data) error {
		row := d.findFixByID(t.FixID)
		if row == nil {
			return repository.ErrNotFound
		}
		if len(t.TriggerLines) > 0 {
			return fmt.Errorf("fix %s stores no heal trigger, not %d trigger nodes", t.FixID, len(t.TriggerLines))
		}
		if len(t.CheckErrors) != len(row.p.ReleaseChecks) {
			return fmt.Errorf("fix %s has %d release checks, not %d", t.FixID, len(row.p.ReleaseChecks), len(t.CheckErrors))
		}
		for node, o := range t.Outcomes {
			if stored, ok := row.p.NodeOutcomes[node]; ok {
				stored.Reason = o.Reason
				row.p.NodeOutcomes[node] = stored
			}
		}
		row.verifyError = t.VerifyError
		for i, e := range t.CheckErrors {
			row.p.ReleaseChecks[i].Error = e
		}
		return nil
	})
}
