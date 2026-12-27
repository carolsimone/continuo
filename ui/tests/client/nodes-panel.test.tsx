// @vitest-environment jsdom
import { describe, it, expect, vi } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import NodesPanel from '../../src/client/NodesPanel';
import { groupAttemptsByTask } from '../../src/client/detail-page-helpers';
import type { Task, TaskAttempt } from '../../src/client/types';
import { anAttempt } from './fixtures/attempt-telemetry';

function task(nodeId: string, status: string): Task {
  const [project_name, schema_name, table_name] = nodeId.split('.');
  return {
    task_id: nodeId, project_name, schema_name, table_name,
    job_name: '', status, attempt: 0, max_retries: 0, created_at: null,
  };
}

const TASKS: Task[] = [
  task('svc-a.sch.n1', 'succeeded'),
  task('svc-a.sch.n2', 'succeeded'),
  task('svc-b.sch.m1', 'failed'),
];

const COLORS = new Map([['svc-a', '#0ea5e9'], ['svc-b', '#f59e0b']]);

const attempt = (task_id: string, overrides: Partial<TaskAttempt>) => anAttempt({ task_id, job_name: task_id, ...overrides });

function setup(overrides: {
  expandedProjects?: Set<string>;
  onProjectToggle?: (svc: string) => void;
  onNodeSelect?: (id: string | null) => void;
  attempts?: TaskAttempt[];
  selectedNodeId?: string | null;
} = {}) {
  return render(
    <NodesPanel
      tasks={TASKS}
      attemptsByTask={groupAttemptsByTask(overrides.attempts ?? [])}
      selectedNodeId={overrides.selectedNodeId ?? null}
      onNodeSelect={overrides.onNodeSelect ?? (() => {})}
      expandedProjects={overrides.expandedProjects ?? new Set()}
      onProjectToggle={overrides.onProjectToggle ?? (() => {})}
      projectColors={COLORS}
    />,
  );
}

describe('NodesPanel project grouping', () => {
  it('renders one collapsed group header per project and hides node rows by default', () => {
    const { container } = setup();
    expect(screen.getByText('svc-a')).toBeInTheDocument();
    expect(screen.getByText('svc-b')).toBeInTheDocument();
    const counts = [...container.querySelectorAll('.nodes-group-count')].map(el => el.textContent);
    expect(counts.sort()).toEqual(['1', '2']);
    expect(screen.queryByText('n1')).toBeNull();
    expect(screen.queryByText('m1')).toBeNull();
  });

  it('orders groups most-severe-first (failed svc-b before succeeded svc-a)', () => {
    const { container } = setup();
    const names = [...container.querySelectorAll('.nodes-group-name')].map(el => el.textContent);
    expect(names).toEqual(['svc-b', 'svc-a']);
  });

  it('shows a rolled-up status pill and the project color dot on the header', () => {
    const { container } = setup();
    const headers = [...container.querySelectorAll('.nodes-group-row')];
    const svcB = headers.find(h => h.textContent?.includes('svc-b'))!;
    expect(svcB.querySelector('.pill-sm--failed')?.textContent).toBe('failed');
    const dot = svcB.querySelector('.nodes-group-dot') as HTMLElement;
    expect(dot.style.background).toBe('rgb(245, 158, 11)'); // #f59e0b
  });

  it('reveals the node rows of an expanded project with columns unchanged', () => {
    setup({ expandedProjects: new Set(['svc-a']) });
    expect(screen.getByText('n1')).toBeInTheDocument();
    expect(screen.getByText('n2')).toBeInTheDocument();
    expect(screen.queryByText('m1')).toBeNull(); // svc-b stays collapsed
    // Node subtitle (project · schema) preserved inside the expanded group.
    expect(screen.getAllByText('svc-a · sch')).toHaveLength(2);
  });

  it('keeps a project header a table row, and toggles the project once per press on it or on its button', async () => {
    const user = userEvent.setup();
    const onProjectToggle = vi.fn();
    setup({ onProjectToggle });
    const header = screen.getByText('svc-a').closest('tr')!;
    expect(screen.getAllByRole('row')).toContain(header);
    expect(header).not.toHaveAttribute('tabindex');
    await user.click(header);
    expect(onProjectToggle.mock.calls).toEqual([['svc-a']]);

    const button = within(header.children[0] as HTMLElement).getByRole('button', { name: 'Nodes of svc-a' });
    button.focus();
    await user.keyboard('{Enter}');
    expect(onProjectToggle).toHaveBeenCalledTimes(2);
    await user.keyboard(' ');
    expect(onProjectToggle).toHaveBeenCalledTimes(3);
    await user.click(button);
    expect(onProjectToggle.mock.calls).toEqual([['svc-a'], ['svc-a'], ['svc-a'], ['svc-a']]);
  });

  it("says on each project header's button whether the project is open", () => {
    setup({ expandedProjects: new Set(['svc-a']) });
    expect(screen.getByRole('button', { name: 'Nodes of svc-a' })).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByRole('button', { name: 'Nodes of svc-b' })).toHaveAttribute('aria-expanded', 'false');
  });

  it('still selects a node row and renders attempt details inside an expanded group', () => {
    const onNodeSelect = vi.fn();
    const attempts: TaskAttempt[] = [attempt('svc-b.sch.m1', {
      status: 'failed', error_message: 'boom', execution_seconds: 3,
      started_at: '2026-01-01T00:00:00Z', finished_at: '2026-01-01T00:01:00Z',
      log_s3_key: 'logs/m1.log',
    })];
    setup({ expandedProjects: new Set(['svc-b']), attempts, onNodeSelect });

    fireEvent.click(screen.getByText('m1'));
    expect(onNodeSelect).toHaveBeenCalledWith('svc-b.sch.m1');
    expect(screen.getAllByText('boom').length).toBeGreaterThan(0);
    expect(screen.getByRole('link', { name: /logs/i }).getAttribute('href'))
      .toContain(encodeURIComponent('logs/m1.log'));
  });

  it('keeps a selection row free of the attempts expander', () => {
    // A NodesPanel row's click selects the node; it never doubles as an
    // attempts toggle.
    const onNodeSelect = vi.fn();
    const attempts: TaskAttempt[] = [
      attempt('svc-b.sch.m1', { attempt: 0, status: 'failed' }),
      attempt('svc-b.sch.m1', { attempt: 1, status: 'failed' }),
    ];
    const { container } = setup({ expandedProjects: new Set(['svc-b']), attempts, onNodeSelect });
    const row = screen.getByText('m1').closest('tr')!;
    expect(row.querySelector('.remediation-chevron')).toBeNull();
    fireEvent.click(row);
    expect(onNodeSelect).toHaveBeenCalledWith('svc-b.sch.m1');
    expect(container.querySelector('.run-attempts')).toBeNull();
  });

  it('orders same-status rows by completed_at descending (last finished first)', () => {
    // n1 finished earlier than n2; without a tiebreak they'd stay in task order (n1, n2).
    const attempts: TaskAttempt[] = [
      attempt('svc-a.sch.n1', { started_at: '2026-01-01T00:00:00Z', finished_at: '2026-01-01T00:01:00Z' }),
      attempt('svc-a.sch.n2', { started_at: '2026-01-01T00:02:00Z', finished_at: '2026-01-01T00:03:00Z' }),
    ];
    const { container } = setup({ expandedProjects: new Set(['svc-a']), attempts });
    const names = [...container.querySelectorAll('.nodes-node-name')].map(el => el.textContent);
    expect(names).toEqual(['n2', 'n1']);
  });

  it('renders a Completed column sourced from the latest attempt finished_at, dash when absent', () => {
    // Column order: Node, Status, Attempt, Time, Error, Started, Completed, Logs.
    const COMPLETED_COL = 6;
    const attempts: TaskAttempt[] = [
      attempt('svc-a.sch.n1', { attempt: 0, started_at: '2025-12-31T23:00:00Z', finished_at: '2025-12-31T23:01:00Z' }),
      attempt('svc-a.sch.n1', { attempt: 1, started_at: '2026-01-01T00:00:00Z', finished_at: '2026-01-01T00:01:00Z' }),
    ];
    const { container } = setup({ expandedProjects: new Set(['svc-a']), attempts });
    expect(screen.getByText('Completed')).toBeInTheDocument();
    const rows = [...container.querySelectorAll('.nodes-table tbody tr')]
      .filter(r => !r.classList.contains('nodes-group-row'));
    const n1Row = rows.find(r => r.textContent?.includes('n1'))!;
    const n2Row = rows.find(r => r.textContent?.includes('n2'))!;
    expect(n1Row.querySelectorAll('td')[COMPLETED_COL].textContent).toBe(
      new Date('2026-01-01T00:01:00Z').toLocaleTimeString(),
    );
    expect(n2Row.querySelectorAll('td')[COMPLETED_COL].textContent).toBe('—');
  });
});
