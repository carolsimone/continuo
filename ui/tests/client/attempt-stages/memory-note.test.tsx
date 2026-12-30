// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { memoryNote } from '../../../src/client/attempt-stages/memory-note';
import { groupAttemptsByTask } from '../../../src/client/detail-page-helpers';
import type { TaskAttempt } from '../../../src/client/types';
import { anAttempt, telemetryOf } from '../fixtures/attempt-telemetry';
import RunTable from '../fixtures/RunTable';

// The attempts of a task and the note a person reads about them. The CLI's tests read the
// same file, so the ui and the CLI say the same of the same task.
interface NoteCase {
  case: string;
  project: string;
  attempts: {
    status: TaskAttempt['status'];
    failure_reason?: string;
    started?: boolean;
    memory_limit_bytes?: number;
    memory_peak_bytes?: number;
  }[];
  note: string;
}
const CASES: NoteCase[] = JSON.parse(
  readFileSync(resolve(import.meta.dirname, '../../../../cli/internal/cmd/run/testdata/memory_notes.json'), 'utf8'),
);

const attemptsOf = ({ attempts }: NoteCase): TaskAttempt[] => attempts.map((a, attempt) => anAttempt({
  attempt, status: a.status, failure_reason: a.failure_reason ?? null,
  started_at: a.started ? '2026-12-30T09:00:00.000Z' : null,
  telemetry: telemetryOf([], 0, {
    memory_limit_bytes: a.memory_limit_bytes ?? null, memory_peak_bytes: a.memory_peak_bytes ?? null,
  }),
}));

const caseNamed = (name: string): NoteCase => {
  const found = CASES.find((c) => c.case === name);
  if (!found) throw new Error(`memory_notes.json has no case "${name}"`);
  return found;
};

describe('memoryNote', () => {
  it.each(CASES.map((c) => [c.case, c] as const))('%s', (_, c) => {
    expect(memoryNote(attemptsOf(c), c.project)).toBe(c.note);
  });

  it('says nothing of a task with no attempt, or with one that was refused', () => {
    expect(memoryNote([], 'ml')).toBe('');
    expect(memoryNote([anAttempt({ status: 'failed', failure_reason: 'seed_full_refresh_disabled' })], 'ml')).toBe('');
  });
});

describe('the memory note on the run page', () => {
  const retried = caseNamed('the second try succeeded');
  const page = (attempts: TaskAttempt[]) => render(
    <RunTable
      tasks={[{
        task_id: 't1', project_name: 'ml', schema_name: 'a', table_name: 'orders', job_name: 'orders',
        status: 'succeeded', attempt: 1, max_retries: 2, created_at: null,
      }]}
      attemptsByTask={groupAttemptsByTask(attempts)} edges={[]}
      expandedProjects={new Set(['ml'])} onProjectToggle={vi.fn()}
    />,
  );
  const note = () => screen.queryByText(/Try 1 was killed/);

  it('stands under the row of a task that succeeded, open or closed, once', () => {
    page(attemptsOf(retried));
    expect(note()!.textContent).toBe('Try 1 was killed at 1 GiB. Try 2 ran with 2 GiB and used 1.3 GiB. Set memory: 2Gi on this node.');
    expect(screen.getByText('memory: 2Gi').tagName).toBe('CODE');

    fireEvent.click(screen.getByRole('button', { name: 'Attempts of orders' }));
    expect(screen.getAllByText(/Try 1 was killed/)).toHaveLength(1);
  });

  it('is not there when no attempt was killed for its memory', () => {
    page([anAttempt()]);
    expect(note()).toBeNull();
  });
});
