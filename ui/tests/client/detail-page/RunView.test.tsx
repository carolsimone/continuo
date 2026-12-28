// @vitest-environment jsdom
import { afterEach, describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import RunView from '../../../src/client/detail-page/RunView';
import { groupAttemptsByTask, resolveActiveGraph } from '../../../src/client/detail-page-helpers';
import type { RunGraph, ScheduleGraph, Task } from '../../../src/client/types';
import { anAttempt, EVERY_STAGE_KNOWN, IN_KUBERNETES_START } from '../fixtures/attempt-telemetry';
import { DBT_QUERIES, serveQueryLists } from '../fixtures/query-list';

afterEach(() => { vi.unstubAllGlobals(); });

const task = {
  task_id: 't1', project_name: 'svc1', schema_name: 'public', table_name: 'orders',
  job_name: 'orders', status: 'running', attempt: 0, max_retries: 0, created_at: null,
} as unknown as Task;
const graph: ScheduleGraph = {
  nodes: [{ node_id: 'svc1.public.orders', node_type: 'dbt-model', schedule_name: 's', dormant: false, last_run_at: null }],
  edges: [],
};

function renderRunView(overrides: Partial<React.ComponentProps<typeof RunView>> = {}, path = '/schedule/s') {
  const props: React.ComponentProps<typeof RunView> = {
    schedule: 's',
    state: 'ready',
    selectedRunId: null,
    run: null,
    tasks: [task],
    attemptsByTask: new Map(),
    activeGraph: graph,
    runGraph: null,
    projects: ['svc1'],
    expandedProjects: new Set(['svc1']),
    onProjectToggle: vi.fn(),
    pastRuns: {
      runs: [], liveRunId: null, liveStatus: null, selectedRunId: null,
      onSelectRun: vi.fn(), page: 0, pageSize: 10, total: 0, onPageChange: vi.fn(),
    },
    performance: { schedule: 's', performance: null, performanceOf: null, runs: 14, setRuns: () => {}, readFailed: false },
    ...overrides,
  };
  return render(<MemoryRouter initialEntries={[path]}><RunView {...props} /></MemoryRouter>);
}

describe('RunView', () => {
  it('renders "No runs yet." for state no-runs', () => {
    renderRunView({ state: 'no-runs', tasks: [] });
    expect(screen.getByText('No runs yet.')).toBeInTheDocument();
    expect(screen.queryByTestId('run-progress-pct')).toBeNull();
  });

  it('says there is no run to show for state unknown', () => {
    renderRunView({ state: 'unknown', tasks: [] });
    expect(screen.getByText('No run to show.')).toBeInTheDocument();
    expect(screen.queryByTestId('run-progress-pct')).toBeNull();
  });

  it('renders "Loading run…" for state loading, and names the past run it loads', () => {
    const { unmount } = renderRunView({ state: 'loading', tasks: [] });
    expect(screen.getByText('Loading run…')).toBeInTheDocument();
    expect(screen.getByText('Fetching the latest run…')).toBeInTheDocument();
    unmount();

    renderRunView({ state: 'loading', tasks: [], selectedRunId: 'old' });
    expect(screen.getByText('Fetching the past run…')).toBeInTheDocument();
  });

  it('says the run cannot be read for state unavailable, without a loading message', () => {
    renderRunView({ state: 'unavailable', tasks: [] });
    expect(screen.getByText('Run unavailable')).toBeInTheDocument();
    expect(screen.queryByText('Loading run…')).toBeNull();
    expect(screen.queryByTestId('run-progress-pct')).toBeNull();
  });

  it('links the shown run to its release from the progress header', () => {
    renderRunView({ releaseId: 'rel-a1b2c3d-201' });
    expect(screen.getByRole('link', { name: 'rel-a1b2c3d-201' })).toHaveAttribute('href', '/releases/rel-a1b2c3d-201');
  });

  it('says a run has no tasks for state no-tasks, without a progress header', () => {
    renderRunView({ state: 'no-tasks', tasks: [] });
    expect(screen.getByText('This run has no tasks.')).toBeInTheDocument();
    expect(screen.queryByText('Loading run…')).toBeNull();
    expect(screen.queryByTestId('run-progress-pct')).toBeNull();
  });

  it('renders the progress header and the list for state ready', () => {
    renderRunView();
    expect(screen.getByTestId('run-progress-pct')).toBeInTheDocument();
    expect(screen.getByText('orders')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /^run$/i })).toHaveClass('tabs__tab--active');
  });

  it('switches to the swimlane with the Graph toggle', async () => {
    const { container } = renderRunView();
    expect(container.querySelector('.swim-node')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: /^graph$/i }));
    await waitFor(() => expect(container.querySelector('.swim-node')).toBeTruthy());
    fireEvent.click(screen.getByRole('button', { name: /^list$/i }));
    expect(container.querySelector('.swim-node')).toBeNull();
  });

  it('keeps the rows, the cards and the queries a person opened, in the order they chose, while the graph or the past runs stand in place of the list', async () => {
    const asked = serveQueryLists(DBT_QUERIES);
    const { container } = renderRunView({
      attemptsByTask: groupAttemptsByTask([
        anAttempt({ attempt: 0, status: 'failed', telemetry: EVERY_STAGE_KNOWN }),
        anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START }),
      ]),
    });
    const openCards = () => Array.from(container.querySelectorAll('.stages-card__what'), (what) => what.textContent);
    const kindsListed = () => (
      Array.from(screen.getByRole('table', { name: 'Queries' }).querySelectorAll('tr'), (row) => row.children[1].textContent).slice(1)
    );
    fireEvent.click(screen.getByText('orders').closest('tr')!);
    const [first, second] = Array.from(container.querySelectorAll('.attempt-row'));
    fireEvent.click(first);
    fireEvent.click(second);
    fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    expect(openCards()).toEqual(['attempt 1 · 48.300s']);
    await screen.findByRole('table', { name: 'Queries' });
    expect(kindsListed()).toEqual(['CREATE', 'SELECT', 'SELECT', 'COMMIT']);
    fireEvent.change(screen.getByLabelText('Order'), { target: { value: 'sent' } });
    expect(kindsListed()).toEqual(['SELECT', 'CREATE', 'SELECT', 'COMMIT']);

    fireEvent.click(screen.getByRole('button', { name: /^graph$/i }));
    await waitFor(() => expect(container.querySelector('.swim-node')).toBeTruthy());
    expect(openCards()).toEqual([]);
    fireEvent.click(screen.getByRole('button', { name: /^list$/i }));
    expect(openCards()).toEqual(['attempt 1 · 48.300s']);
    expect(kindsListed()).toEqual(['SELECT', 'CREATE', 'SELECT', 'COMMIT']);

    fireEvent.click(screen.getByRole('tab', { name: /past runs/i }));
    expect(openCards()).toEqual([]);
    fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));
    expect(openCards()).toEqual(['attempt 1 · 48.300s']);
    expect(kindsListed()).toEqual(['SELECT', 'CREATE', 'SELECT', 'COMMIT']);
    expect(asked).toHaveLength(1);
  });

  it.each([
    ['had not come yet', DBT_QUERIES],
    ['could not be read', 'fails' as const],
  ])('asks again, once the list is back from behind the graph, for queries that %s', async (_what, firstAnswer) => {
    serveQueryLists(firstAnswer, DBT_QUERIES);
    const { container } = renderRunView({
      attemptsByTask: groupAttemptsByTask([anAttempt({ telemetry: EVERY_STAGE_KNOWN })]),
    });
    fireEvent.click(screen.getByText('orders').closest('tr')!);
    fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    if (firstAnswer === 'fails') await screen.findByText(/^Could not read the queries of this attempt\./);
    expect(screen.queryByRole('table', { name: 'Queries' })).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: /^graph$/i }));
    await waitFor(() => expect(container.querySelector('.swim-node')).toBeTruthy());
    fireEvent.click(screen.getByRole('button', { name: /^list$/i }));
    expect(await screen.findByRole('table', { name: 'Queries' })).toBeInTheDocument();
  });

  it("names a node's runtime after its type in the run's own graph, never in the one that stands in for it", () => {
    const attemptsByTask = groupAttemptsByTask([anAttempt({ telemetry: EVERY_STAGE_KNOWN })]);
    const runtimes = () => screen.getAllByRole('img').map((bar) => bar.getAttribute('aria-label')!.split('; ')[2]);
    // The bar of the whole run, which adds up every node, and the one of the node.
    const runGraph: RunGraph = {
      nodes: [{ node_id: 'svc1.public.orders', node_type: 'python-node', schedule_name: 's', status: 'running' }],
      edges: [], run_promotion_seq: 1, latest_promotion_seq: 2,
    };
    const { unmount } = renderRunView({ attemptsByTask, runGraph });
    expect(runtimes()).toEqual(['runtime 13% · 6s', 'Python 6.400s']);
    unmount();
    renderRunView({ attemptsByTask, runGraph: null });
    expect(runtimes()).toEqual(['runtime 13% · 6s', 'runtime 6.400s']);
  });

  it('shows the past runs list on the Past runs tab, with the history size on the tab', () => {
    const onSelectRun = vi.fn();
    const { container } = renderRunView({
      pastRuns: {
        runs: [{ run_id: 'r1', schedule_name: 's', status: 'failed', created_at: '2026-09-01T10:00:00Z', completed_at: '2026-09-01T10:05:00Z' }],
        liveRunId: null, liveStatus: null, selectedRunId: null,
        onSelectRun, page: 0, pageSize: 10, total: 7, onPageChange: vi.fn(),
      },
    }, '/schedule/s?panel=runs');
    expect(screen.queryByTestId('run-progress-pct')).toBeNull();
    expect(screen.getByRole('tab', { name: /past runs/i })).toHaveTextContent('7');
    fireEvent.click(container.querySelector('.run-row')!);
    expect(onSelectRun).toHaveBeenCalledWith('r1');
  });

  // A schedule's run whose seed load creates the seed's table again rebuilds the
  // dormant view below it. The run view reads the run's own graph, where no
  // node is dormant, and paints the view by its task: a failed rebuild shows
  // failed, with the rebuild's reason, and never with the dormant look.
  it('paints a dormant view the run rebuilds with its task status', async () => {
    const reason = 'rebuild: dropped by the load of public.seed_rates';
    const runGraph: RunGraph = {
      nodes: [
        { node_id: 'svc1.public.seed_rates', node_type: 'dbt-seed', schedule_name: 'daily', status: 'succeeded' },
        { node_id: 'svc1.public.rates_view', node_type: 'dbt-model', schedule_name: '', status: 'failed', plan_reason: reason },
      ],
      edges: [{ from_node_id: 'svc1.public.seed_rates', to_node_id: 'svc1.public.rates_view' }],
      run_promotion_seq: 3,
      latest_promotion_seq: 3,
    };
    const tasks = [
      { ...task, task_id: 't-seed', table_name: 'seed_rates', job_name: 'seed_rates', status: 'succeeded' },
      { ...task, task_id: 't-view', table_name: 'rates_view', job_name: 'rates_view', status: 'failed', plan_reason: reason },
    ] as Task[];
    const activeGraph = resolveActiveGraph({
      mode: 'run', scheduleGraph: null, liveRunGraph: runGraph, selectedRunGraph: null, selectedRunId: null,
    });
    expect(activeGraph?.nodes.find((n) => n.node_id === 'svc1.public.rates_view')?.dormant).toBe(false);

    const { container } = renderRunView({ tasks, activeGraph });
    fireEvent.click(screen.getByRole('button', { name: /^graph$/i }));

    const view = await waitFor(() => {
      const el = Array.from(container.querySelectorAll<HTMLElement>('.swim-node'))
        .find((n) => n.textContent === 'rates_view');
      expect(el).toBeTruthy();
      return el!;
    });
    expect(view).toHaveClass('fail');
    expect(view.getAttribute('title')).toBe(`svc1.public.rates_view — ${reason}`);
    expect(container.querySelector('.graph-node-chip--dormant')).toBeNull();
    expect(screen.queryByRole('button', { name: 'Run rates_view' })).toBeNull();
  });
});
