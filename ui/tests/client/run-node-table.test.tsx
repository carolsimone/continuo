// @vitest-environment jsdom
import { afterEach, describe, it, expect, vi } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { groupAttemptsByTask } from '../../src/client/detail-page-helpers';
import type { Task, TaskAttempt } from '../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, ended, EVERY_STAGE_KNOWN, IN_KUBERNETES_START, NO_BREAKDOWN, telemetryOf,
} from './fixtures/attempt-telemetry';
import { DBT_QUERIES, serveQueryLists } from './fixtures/query-list';
import { openedNodePage } from './fixtures/RunPage';
import RunTable from './fixtures/RunTable';
import { cellsOf, marksOf, openStateOf } from './fixtures/table';

const task = (name: string, status: string, overrides: Partial<Task> = {}): Task => ({
  task_id: name, project_name: 'core', schema_name: 'a', table_name: name,
  job_name: name, status, attempt: 0, max_retries: 2, created_at: null,
  ...overrides,
});
const tasks = [task('ok_node', 'succeeded'), task('bad_node', 'failed')];
const noAttempts = new Map<string, TaskAttempt[]>();

const attempt = (task_id: string, n: number, overrides: Partial<TaskAttempt> = {}) =>
  anAttempt({ task_id, attempt: n, job_name: `${task_id}-${n}`, status: 'failed', ...overrides });

afterEach(() => { vi.unstubAllGlobals(); });

describe('RunNodeTable', () => {
  it('filters to failed nodes only', () => {
    render(
      <RunTable tasks={tasks} attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(screen.getByText('ok_node')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /^failed/i }));
    expect(screen.queryByText('ok_node')).not.toBeInTheDocument();
    expect(screen.getByText('bad_node')).toBeInTheDocument();
  });

  it('has a column for each thing it says of a node', () => {
    render(
      <RunTable tasks={tasks} attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(screen.getAllByRole('columnheader').map((th) => th.textContent))
      .toEqual(['Node', 'Status', 'Attempt', 'Time', 'Error', 'Started', 'Completed', 'Logs']);
  });

  it('orders a group\'s rows by dependency depth via intraProjectOrder', () => {
    const depTasks = [task('downstream', 'succeeded'), task('upstream', 'succeeded')];
    const edges = [{ from_node_id: 'core.a.upstream', to_node_id: 'core.a.downstream' }];
    const { container } = render(
      <RunTable tasks={depTasks} attemptsByTask={noAttempts} edges={edges}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const names = [...container.querySelectorAll('.nodes-node-name')].map((el) => el.textContent);
    expect(names).toEqual(['upstream', 'downstream']);
  });

  it('Failed badge counts failed AND skipped, matching what the filter reveals', () => {
    const mixed = [task('ok_node', 'succeeded'), task('bad_node', 'failed'), task('skip_node', 'skipped')];
    render(
      <RunTable tasks={mixed} attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    // Badge reads failed(1) + skipped(1) = 2, matching the rows the click shows.
    const failedBtn = screen.getByRole('button', { name: /^failed 2$/i });
    fireEvent.click(failedBtn);
    expect(screen.getByText('bad_node')).toBeInTheDocument();
    expect(screen.getByText('skip_node')).toBeInTheDocument();
    expect(screen.queryByText('ok_node')).not.toBeInTheDocument();
  });

  it('auto-expands and shows a matching group when filtering by text search', () => {
    render(
      <RunTable tasks={tasks} attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set()} onProjectToggle={vi.fn()} />,
    );
    // Collapsed by default (expandedProjects is empty): rows are hidden.
    expect(screen.queryByText('bad_node')).not.toBeInTheDocument();
    fireEvent.change(screen.getByPlaceholderText(/filter nodes/i), { target: { value: 'bad' } });
    expect(screen.getByText('bad_node')).toBeInTheDocument();
    expect(screen.queryByText('ok_node')).not.toBeInTheDocument();
  });

  it('gives a project no button while a filter keeps it open, and a click on its header changes nothing', () => {
    const onProjectToggle = vi.fn();
    render(
      <RunTable tasks={tasks} attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set()} onProjectToggle={onProjectToggle} />,
    );
    const header = () => screen.getByText('core').closest('tr')!;
    fireEvent.click(screen.getByRole('button', { name: /^failed/i }));
    expect(openStateOf(header())).toBeNull();
    expect(header()).toHaveClass('nodes-row--static');
    fireEvent.click(header());
    expect(onProjectToggle).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole('button', { name: /^all/i }));
    expect(openStateOf(header())).toBe('false');
    expect(header()).not.toHaveClass('nodes-row--static');
    fireEvent.click(screen.getByRole('button', { name: 'Nodes of core' }));
    fireEvent.click(header());
    expect(onProjectToggle.mock.calls).toEqual([['core'], ['core']]);
  });

  it.each([
    ['test', '/node/core.a.orders?operation=test'],
    ['build', '/node/core.a.orders?operation=build'],
    ['run', '/node/core.a.orders'],
    // The history of the operation run holds the full refreshes too, and the node page
    // must not open with Full refresh already chosen.
    ['full_refresh', '/node/core.a.orders'],
  ])("links the name of a node to its page, on the history of the task's operation %s", (operation, address) => {
    render(
      <RunTable tasks={[task('orders', 'pending', { operation })]} attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(screen.getByRole('link', { name: 'orders' })).toHaveAttribute('href', address);
  });

  it("opens the node's page from its name with the way back to the run page as it was, and leaves the attempts closed", () => {
    render(
      <RunTable address="/schedule/daily?run=r1&status=failed" tasks={[task('bad_node', 'failed')]}
        attemptsByTask={groupAttemptsByTask([attempt('bad_node', 0)])} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const link = screen.getByRole('link', { name: 'bad_node' });
    const row = link.closest('tr')!;
    // The browser opens a Cmd-click elsewhere, so the page stays, and so do its attempts.
    fireEvent.click(link, { metaKey: true });
    expect(openStateOf(row)).toBe('false');
    fireEvent.click(row);
    expect(openStateOf(row)).toBe('true');

    fireEvent.click(link);
    expect(openedNodePage()).toEqual({
      address: '/node/core.a.bad_node',
      state: { from: { type: 'schedule', name: 'daily', mode: 'run', search: '?run=r1&status=failed' } },
    });
  });

  it('reads the Attempt column as attempt+1 / max_retries+1', () => {
    const { container } = render(
      <RunTable tasks={[task('retried', 'running', { attempt: 1, max_retries: 2 })]}
        attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(container.querySelector('.nodes-attempt')?.textContent).toBe('2 / 3');
  });

  it('reads the Attempt column as the attempt number alone when max_retries is 0', () => {
    // max_retries 0 is a task with no stored retry budget, or the default
    // one; "1 / 1" would claim it has a single allowed attempt.
    const { container } = render(
      <RunTable tasks={[task('unbudgeted', 'running', { attempt: 0, max_retries: 0 })]}
        attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(container.querySelector('.nodes-attempt')?.textContent).toBe('1');
  });

  it('expands a retried task into every attempt, with where the time of each went', () => {
    const attempts = groupAttemptsByTask([
      attempt('bad_node', 0, {
        status: 'failed', failure_class: 'resource', failure_reason: 'oom_killed', telemetry: EVERY_STAGE_KNOWN,
        error_message: 'first failure', log_s3_key: 'logs/bad_node-0.log',
      }),
      attempt('bad_node', 1, {
        status: 'failed', failure_class: 'task', failure_reason: 'exit_code',
        telemetry: { ...CONTINUO_LEASE_WAIT_UNKNOWN, stages: CONTINUO_LEASE_WAIT_UNKNOWN.stages.slice(1) },
        error_message: 'second failure', log_s3_key: 'logs/bad_node-1.log',
      }),
    ]);
    const { container } = render(
      <RunTable tasks={[task('bad_node', 'failed', { attempt: 1 })]} attemptsByTask={attempts} edges={[]}
        nodeTypes={new Map([['core.a.bad_node', 'dbt-model']])}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );

    // The task row reads its Error and Logs cells from the highest-numbered attempt.
    expect(screen.getAllByText('second failure').length).toBeGreaterThan(0);
    expect(screen.queryByText('first failure')).toBeNull();
    expect(screen.getByRole('link', { name: 'logs' }).getAttribute('href'))
      .toContain(encodeURIComponent('logs/bad_node-1.log'));

    // Collapsed by default: no attempts block until the row is opened.
    const row = screen.getByText('bad_node').closest('tr')!;
    expect(openStateOf(row)).toBe('false');
    expect(container.querySelector('.run-attempts')).toBeNull();
    // Its Time cell adds up both attempts.
    expect(cellsOf(row)[3]).toBe('1m 35.100s · 2 attempts');

    fireEvent.click(row);
    expect(openStateOf(row)).toBe('true');
    const block = container.querySelector('.run-attempts') as HTMLElement;
    expect(block.closest('td')?.getAttribute('colspan')).toBe('8');
    const headers = within(block).getAllByRole('columnheader').map((th) => th.textContent);
    expect(headers).toEqual(['#', 'Status', 'Class · reason', 'Time', 'continuo', 'Kubernetes', 'dbt', 'warehouse', 'Log']);

    const [first, second] = Array.from(block.querySelectorAll('.attempt-row'));
    expect(cellsOf(first)).toEqual([
      '1', 'failed', 'resource · oom_killed', '48.300s', '2.920s', '3.380s', '6.400s', '35.600s', 'open log ↗',
    ]);
    expect(cellsOf(second)).toEqual([
      '2', 'failed', 'task · exit_code', '46.800s', '1.420s', '3.380s', '6.400s', '35.600s', 'open log ↗',
    ]);
    expect(second.querySelector('.pill-sm')?.className).toContain('pill-sm--failed');
    expect(within(second as HTMLElement).getByRole('link', { name: 'open log ↗' }).getAttribute('href'))
      .toContain(encodeURIComponent('logs/bad_node-1.log'));
    // Both bars are drawn to the scale of the longer attempt.
    expect(Array.from(block.querySelectorAll<HTMLElement>('.stage-bar'), (bar) => bar.style.width))
      .toEqual(['100%', `${(100 * 46_800) / 48_300}%`]);

    fireEvent.click(row);
    expect(container.querySelector('.run-attempts')).toBeNull();
  });

  it('stays a table row with cells, and opens from a button in its first cell', async () => {
    const user = userEvent.setup();
    const attempts = groupAttemptsByTask([
      attempt('bad_node', 0, { telemetry: EVERY_STAGE_KNOWN, log_s3_key: 'logs/bad_node-0.log' }),
    ]);
    const { container } = render(
      <RunTable tasks={[task('bad_node', 'failed')]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const row = screen.getByText('bad_node').closest('tr')!;
    expect(screen.getAllByRole('row')).toContain(row);
    expect(row).not.toHaveAttribute('tabindex');
    const attemptsButton = within(row.children[0] as HTMLElement).getByRole('button', { name: 'Attempts of bad_node' });
    expect(attemptsButton.getAttribute('aria-expanded')).toBe('false');

    attemptsButton.focus();
    await user.keyboard('{Enter}');
    expect(attemptsButton.getAttribute('aria-expanded')).toBe('true');
    const attemptRow = container.querySelector<HTMLElement>('.attempt-row')!;
    expect(screen.getAllByRole('row')).toContain(attemptRow);
    expect(attemptRow).not.toHaveAttribute('tabindex');
    const stagesButton = within(attemptRow.children[0] as HTMLElement).getByRole('button', { name: 'Stages of attempt 1' });
    expect(stagesButton.getAttribute('aria-expanded')).toBe('true');

    stagesButton.focus();
    await user.keyboard(' ');
    expect(stagesButton.getAttribute('aria-expanded')).toBe('false');
    expect(container.querySelector('.stages-card')).toBeNull();

    await user.click(attemptsButton);
    expect(container.querySelector('.run-attempts')).toBeNull();
  });

  it("opens the newest attempt's stages with the block, and any other attempt's on a click", () => {
    const attempts = groupAttemptsByTask([
      attempt('retried', 0, { status: 'failed', telemetry: EVERY_STAGE_KNOWN }),
      attempt('retried', 1, { status: 'queued', telemetry: IN_KUBERNETES_START }),
    ]);
    const { container } = render(
      <RunTable tasks={[task('retried', 'queued', { attempt: 1 })]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const cards = () => Array.from(container.querySelectorAll('.stages-card__what'), (what) => what.textContent);
    fireEvent.click(screen.getByText('retried').closest('tr')!);
    expect(cards()).toEqual(['attempt 2 · 9.000s so far']);

    const [first, second] = Array.from(container.querySelectorAll('.attempt-row'));
    expect([first, second].map(openStateOf)).toEqual(['false', 'true']);
    fireEvent.click(first);
    expect(cards()).toEqual(['attempt 1 · 48.300s', 'attempt 2 · 9.000s so far']);
    expect(Array.from(container.querySelectorAll('.stages-card__where'), (where) => where.textContent)).toEqual([
      'pod orders-t1-x7k2m · machine machine-1 · CPU time 6.412s · memory peak 393.8 MiB of 1 GiB',
      'pod orders-t1-r1-b9q4z · machine machine-2',
    ]);
    // The continuo lease wait is a stage of the first attempt, and only of it.
    const leaseWaits = screen.getAllByText('continuo lease wait').map((name) => name.closest('li')!);
    expect(leaseWaits.map((li) => cellsOf(li.querySelector('.stage-row')!))).toEqual([
      ['continuo lease wait', '1.500s', ''],
      ['continuo lease wait', '—', 'first attempt only'],
    ]);

    fireEvent.click(second);
    expect(cards()).toEqual(['attempt 1 · 48.300s']);
  });

  it('reads the queries of an attempt once its card is open, and leaves their list open while the run is polled', async () => {
    const asked = serveQueryLists(DBT_QUERIES);
    const props = {
      tasks: [task('retried', 'running')], edges: [], expandedProjects: new Set(['core']), onProjectToggle: vi.fn(),
    };
    const failed = attempt('retried', 0, { status: 'failed', telemetry: EVERY_STAGE_KNOWN });
    const { container, rerender } = render(<RunTable {...props} attemptsByTask={groupAttemptsByTask([failed])} />);
    const row = screen.getByText('retried').closest('tr')!;
    expect(asked).toEqual([]);
    fireEvent.click(row);
    expect(asked).toEqual(['/api/attempts/retried/0/queries']);

    fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    expect(await screen.findByRole('table', { name: 'Queries' })).toBeInTheDocument();
    rerender(
      <RunTable {...props} attemptsByTask={groupAttemptsByTask([
        failed, attempt('retried', 1, { status: 'queued', telemetry: IN_KUBERNETES_START }),
      ])} />,
    );
    expect(screen.getByRole('table', { name: 'Queries' })).toBeInTheDocument();
    expect(asked).toEqual(['/api/attempts/retried/0/queries']);

    fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    expect(container.querySelector('.query-list')).toBeNull();

    // A task that is closed and opened again starts with its queries closed.
    fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    fireEvent.click(row);
    fireEvent.click(row);
    expect(container.querySelector('.query-list')).toBeNull();
  });

  it('reads the queries again when a person closes and opens a list that could not be read', async () => {
    serveQueryLists('fails', DBT_QUERIES);
    const attempts = groupAttemptsByTask([attempt('retried', 0, { telemetry: EVERY_STAGE_KNOWN })]);
    render(
      <RunTable tasks={[task('retried', 'failed')]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    fireEvent.click(screen.getByText('retried').closest('tr')!);
    const toggle = () => fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    toggle();
    expect(await screen.findByText(/Could not read the queries of this attempt/)).toBeInTheDocument();
    toggle();
    toggle();
    expect(await screen.findByRole('table', { name: 'Queries' })).toBeInTheDocument();
    expect(screen.queryByText(/Could not read the queries of this attempt/)).toBeNull();
  });

  it('leaves the cards a person opened as they are when a poll brings another attempt', () => {
    const props = {
      tasks: [task('retried', 'running')], edges: [], expandedProjects: new Set(['core']), onProjectToggle: vi.fn(),
    };
    const failed = attempt('retried', 0, { status: 'failed', telemetry: EVERY_STAGE_KNOWN });
    const { container, rerender } = render(<RunTable {...props} attemptsByTask={groupAttemptsByTask([failed])} />);
    fireEvent.click(screen.getByText('retried').closest('tr')!);
    rerender(
      <RunTable {...props} attemptsByTask={groupAttemptsByTask([
        failed, attempt('retried', 1, { status: 'queued', telemetry: IN_KUBERNETES_START }),
      ])} />,
    );
    expect(Array.from(container.querySelectorAll('.attempt-row'), openStateOf)).toEqual(['true', 'false']);
  });

  it('keeps the cards a person opened while a filter hides the task between two attempts', () => {
    const props = { edges: [], expandedProjects: new Set(['core']), onProjectToggle: vi.fn() };
    const failed = attempt('retried', 0, { telemetry: EVERY_STAGE_KNOWN });
    const both = groupAttemptsByTask([failed, attempt('retried', 1, { status: 'queued', telemetry: IN_KUBERNETES_START })]);
    const { container, rerender } = render(
      <RunTable {...props} tasks={[task('retried', 'running')]} attemptsByTask={groupAttemptsByTask([failed])} />,
    );
    fireEvent.click(screen.getByRole('button', { name: /^running/i }));
    fireEvent.click(screen.getByText('retried').closest('tr')!);

    rerender(<RunTable {...props} tasks={[task('retried', 'queued', { attempt: 1 })]} attemptsByTask={both} />);
    expect(screen.queryByText('retried')).toBeNull();
    rerender(<RunTable {...props} tasks={[task('retried', 'running', { attempt: 1 })]} attemptsByTask={both} />);
    expect(Array.from(container.querySelectorAll('.attempt-row'), openStateOf)).toEqual(['true', 'false']);
  });

  it('says nothing of a continuo lease wait on a later attempt of a task that never has one, such as a test', () => {
    const attempts = groupAttemptsByTask([
      attempt('not_null_orders', 0, {
        telemetry: { ...EVERY_STAGE_KNOWN, stages: EVERY_STAGE_KNOWN.stages.slice(1), whole_milliseconds: 46_800 },
      }),
      attempt('not_null_orders', 1, { status: 'queued', telemetry: IN_KUBERNETES_START }),
    ]);
    const { container } = render(
      <RunTable tasks={[task('not_null_orders', 'queued', { attempt: 1 })]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    fireEvent.click(screen.getByText('not_null_orders').closest('tr')!);
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 2 · 9.000s so far');
    expect(screen.queryByText('continuo lease wait')).toBeNull();
  });

  it('shows where the time of each node went, to the scale of the longest node of the run', () => {
    const attempts = groupAttemptsByTask([
      attempt('ok_node', 0, { status: 'succeeded', telemetry: { ...EVERY_STAGE_KNOWN, whole_milliseconds: 48_300 } }),
      attempt('bad_node', 0, { telemetry: telemetryOf([ended('runtime', 12_075)], 12_075) }),
    ]);
    render(
      <RunTable tasks={tasks} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const timeOf = (name: string) => {
      const cell = screen.getByText(name).closest('tr')!.children[3] as HTMLElement;
      return [cell.textContent, within(cell).getByRole('img').style.width];
    };
    expect(timeOf('ok_node')).toEqual(['48.300s', '100%']);
    expect(timeOf('bad_node')).toEqual(['12.075s', '25%']);
    // A filter that hides the longest node changes no bar.
    fireEvent.click(screen.getByRole('button', { name: /^failed/i }));
    expect(timeOf('bad_node')).toEqual(['12.075s', '25%']);
  });

  it('marks no node as slower than another', () => {
    const ran = (name: string, milliseconds: number) => attempt(name, 0, {
      status: 'succeeded', telemetry: telemetryOf([ended('runtime', milliseconds)], milliseconds),
    });
    render(
      <RunTable tasks={[task('quick', 'succeeded'), task('slow', 'succeeded')]}
        attemptsByTask={groupAttemptsByTask([ran('quick', 60_000), ran('slow', 6_000_000)])} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const row = (name: string) => screen.getByText(name).closest('tr')!;
    expect(cellsOf(row('slow'))[3]).toBe('1h 40m 0.000s');
    expect(marksOf(row('slow'))).toEqual(marksOf(row('quick')));
  });

  it("names the runtime of each node after the node's type in the run, and says \"runtime\" for a type nobody told", () => {
    const names = ['orders', 'daily_kpis', 'mystery'];
    render(
      <RunTable
        tasks={names.map((name) => task(name, 'succeeded'))}
        attemptsByTask={groupAttemptsByTask(names.map((name) => attempt(name, 0, { telemetry: NO_BREAKDOWN })))}
        edges={[]}
        nodeTypes={new Map([['core.a.orders', 'dbt-model'], ['core.a.daily_kpis', 'python-node']])}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const runtimeOf = (name: string) => {
      const row = screen.getByText(name).closest('tr')!;
      return within(row).getByRole('img').getAttribute('aria-label')!.split('; ')[2];
    };
    expect(names.map(runtimeOf)).toEqual([
      'dbt (no breakdown) 42.000s', 'Python (no breakdown) 42.000s', 'runtime (no breakdown) 42.000s',
    ]);
    fireEvent.click(screen.getByText('daily_kpis').closest('tr')!);
    expect(screen.getByRole('columnheader', { name: 'Python' })).toBeInTheDocument();
    expect(screen.getByText('Python (no breakdown)', { selector: '.stage-row__name' })).toBeInTheDocument();
  });

  it('says beside the filters which colour is which system, and what else a bar of the run has', () => {
    const legend = (attempts: TaskAttempt[]) => {
      const { container, unmount } = render(
        <RunTable tasks={tasks} attemptsByTask={groupAttemptsByTask(attempts)} edges={[]}
          expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
      );
      const names = Array.from(container.querySelectorAll('.run-filters .system-name'), (name) => name.textContent);
      unmount();
      return names;
    };
    expect(legend([attempt('ok_node', 0, { telemetry: EVERY_STAGE_KNOWN })]))
      .toEqual(['continuo', 'Kubernetes', 'runtime', 'warehouse']);
    expect(legend([
      attempt('ok_node', 0, { telemetry: CONTINUO_LEASE_WAIT_UNKNOWN }), attempt('bad_node', 0, { telemetry: NO_BREAKDOWN }),
    ])).toEqual(['continuo', 'Kubernetes', 'runtime', 'warehouse', 'runtime (no breakdown)', 'unknown']);
    expect(legend([])).toEqual([]);
  });

  it('a task without attempts has no expander', () => {
    const attempts = groupAttemptsByTask([attempt('bad_node', 0, { status: 'dispatched' })]);
    const { container } = render(
      <RunTable tasks={tasks} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    const okRow = screen.getByText('ok_node').closest('tr')!;
    expect(screen.getAllByRole('row')).toContain(okRow);
    expect(okRow).not.toHaveAttribute('tabindex');
    expect(within(okRow).queryByRole('button')).toBeNull();
    fireEvent.click(okRow);
    expect(container.querySelector('.run-attempts')).toBeNull();

    const badRow = screen.getByText('bad_node').closest('tr')!;
    expect(within(badRow).getByRole('button', { name: 'Attempts of bad_node' })).toBeInTheDocument();
    fireEvent.click(badRow);
    const block = container.querySelector('.run-attempts') as HTMLElement;
    const cells = Array.from(within(block).getAllByRole('row')[1].querySelectorAll('td'), (td) => td.textContent);
    // An attempt with no stages has nothing to open: no button and no card.
    expect(cells).toEqual(['1', 'dispatched', '—', '—', '—', '—', '—', '—', '—']);
    const only = within(block).getAllByRole('row')[1];
    expect(only.querySelector('.pill-sm')?.className).toContain('pill-sm--pending');
    expect(only).not.toHaveAttribute('tabindex');
    expect(within(only).queryByRole('button')).toBeNull();
    fireEvent.click(only);
    expect(container.querySelector('.stages-card')).toBeNull();
  });

  it('shows a task operation and its reason', () => {
    render(
      <RunTable
        tasks={[
          task('seed_table_1', 'succeeded', { operation: 'full_refresh', plan_reason: 'columns changed' }),
          task('seed_table_1_view', 'succeeded', {
            operation: 'run', plan_reason: 'rebuild: dropped by the load of e2e_schema.seed_table_1',
          }),
          task('plain', 'succeeded', { operation: 'run', plan_reason: null }),
        ]}
        attemptsByTask={noAttempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(screen.getAllByText('Full refresh')).toHaveLength(1);
    expect(screen.getByText('Full refresh').className).toContain('pill-sm--muted');
    expect(screen.getByText('columns changed').className).toContain('task-reason');
    expect(screen.getByText('rebuild: dropped by the load of e2e_schema.seed_table_1')).toBeInTheDocument();
    expect(screen.getByText('plain').closest('td')!.querySelector('.task-reason')).toBeNull();
  });

  it('lists the findings of a failed dependents check in the expanded attempt', () => {
    const attempts = groupAttemptsByTask([attempt('seed_table_1', 0, {
      failure_class: 'invalid', failure_reason: 'unowned_dependents',
      dependents_check: {
        drop_semantics: 'cascade', completeness: 'complete', checked: true,
        dependents: [
          { schema: 'bi', name: 'fx_rates_report', kind: 'view', owner: 'bi', depth: 1, allowed: false },
          { schema: 'e2e_schema', name: 'seed_table_1_view', kind: 'view', owner: 'core', depth: 1, allowed: true },
        ],
        drops: [],
      },
    })]);
    render(
      <RunTable tasks={[task('seed_table_1', 'failed')]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    expect(screen.queryByText('bi.fx_rates_report (view, owner bi)')).toBeNull();
    fireEvent.click(screen.getByText('seed_table_1').closest('tr')!);
    expect(screen.getByText('bi.fx_rates_report (view, owner bi)')).toBeInTheDocument();
    expect(screen.queryByText(/seed_table_1_view/)).toBeNull();
  });

  // On a late-binding warehouse continuo drops the objects an operator
  // acknowledged once the seed's load has succeeded; an object it could not
  // drop is still there, so the attempt lists it with why.
  it('lists the acknowledged objects the drop after the load could not remove', () => {
    const attempts = groupAttemptsByTask([attempt('seed_table_1', 0, {
      status: 'succeeded',
      dependents_check: {
        drop_semantics: 'late_binding', completeness: 'best_effort', checked: true,
        dependents: [{ schema: 'bi', name: 'fx_rates_report', kind: 'view', owner: '', depth: 1, allowed: true }],
        drops: [
          { schema: 'bi', name: 'fx_rates_report', kind: 'view', outcome: 'failed', error: 'Access Denied' },
          { schema: 'bi', name: 'fx_daily', kind: 'view', outcome: 'dropped', error: '' },
          { schema: 'bi', name: 'old_view', kind: '', outcome: 'skipped', error: '' },
        ],
      },
    })]);
    render(
      <RunTable tasks={[task('seed_table_1', 'succeeded')]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    fireEvent.click(screen.getByText('seed_table_1').closest('tr')!);
    expect(screen.getByText('not dropped')).toBeInTheDocument();
    expect(screen.getByText('bi.fx_rates_report: Access Denied')).toBeInTheDocument();
    expect(screen.queryByText(/fx_daily/)).toBeNull();
    expect(screen.queryByText(/old_view/)).toBeNull();
  });

  it('adds no findings row when the dependents check found nothing outside the allowed set', () => {
    const attempts = groupAttemptsByTask([attempt('seed_table_1', 0, {
      status: 'succeeded',
      dependents_check: {
        drop_semantics: 'cascade', completeness: 'complete', checked: true,
        dependents: [{ schema: 'e2e_schema', name: 'v', kind: 'view', owner: 'core', depth: 1, allowed: true }],
        drops: [{ schema: 'bi', name: 'fx_daily', kind: 'view', outcome: 'dropped', error: '' }],
      },
    })]);
    const { container } = render(
      <RunTable tasks={[task('seed_table_1', 'succeeded')]} attemptsByTask={attempts} edges={[]}
        expandedProjects={new Set(['core'])} onProjectToggle={vi.fn()} />,
    );
    fireEvent.click(screen.getByText('seed_table_1').closest('tr')!);
    expect(container.querySelector('.remediation-subrow')).toBeNull();
  });
});
