package outbox

import (
	"context"
	"fmt"
	"log/slog"
)

// NewPostgresRepositoryForTest exposes the concrete repository (with
// ScheduleRetry and CountTerminal) to package-external tests. Production code
// uses NewPostgresRepository (interface) for writers and the processor builds
// the concrete type in-package.
func NewPostgresRepositoryForTest(exec Executor, tableName string, logger *slog.Logger) *postgresRepository {
	return newPostgresRepository(exec, tableName, logger)
}

// ClaimQueryForTest exposes the relay's claim query so tests can check its plan.
func ClaimQueryForTest(table string) string { return claimQuery(table) }

// RefillClaimQueryForTest exposes the relay's later claim within one batch so
// tests can check its plan.
func RefillClaimQueryForTest(table string) string { return refillClaimQuery(table) }

// DrainForTest runs one drain of the processor, as Run does on each wake.
func (p *Processor) DrainForTest(ctx context.Context) { p.drain(ctx) }

// SetAfterDrainHookForTest makes the processor call f each time a drain ends.
// Call it before Run.
func (p *Processor) SetAfterDrainHookForTest(f func()) { p.afterDrain = f }

// EntriesForTest reads every row of tableName through exec, whatever its
// status, in (created_at, id) order, scanned as the repository scans a row.
func EntriesForTest(ctx context.Context, exec Executor, tableName string) ([]*Entry, error) {
	var rows []*outboxRow
	if err := exec.SelectContext(ctx, &rows, fmt.Sprintf(`
		SELECT id, message_processing_id, aggregate_type, aggregate_id, event_type, payload, stream_name,
		       status, retry_count, created_at, processed_at, error_message, next_attempt_at
		FROM %s ORDER BY created_at, id`, tableName)); err != nil {
		return nil, fmt.Errorf("read every entry of %s: %w", tableName, err)
	}
	entries := make([]*Entry, 0, len(rows))
	for _, r := range rows {
		entries = append(entries, entryFromRow(r))
	}
	return entries, nil
}
