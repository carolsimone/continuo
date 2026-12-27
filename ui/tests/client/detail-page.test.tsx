// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, waitFor, fireEvent, within, act } from '@testing-library/react';
import { MemoryRouter, Routes, Route, useNavigate } from 'react-router';
import DetailPage from '../../src/client/DetailPage';
import { TaskAttempt } from '../../src/client/types';
import { anAttempt, EVERY_STAGE_KNOWN } from './fixtures/attempt-telemetry';
import { cellsOf } from './fixtures/table';

// The `url` argument lets a route handler inspect query params (e.g. `offset`)
// to serve a distinct page per request. Existing handlers that ignore the
// extra argument (`async () => (...)`) keep working unchanged.
function mockFetchSequence(routes: Record<string, (url: string) => Promise<unknown>>) {
  return vi.fn(async (input: RequestInfo | URL) => {
    const url = typeof input === 'string' ? input : input.toString();
    for (const [pattern, handler] of Object.entries(routes)) {
      if (url.includes(pattern)) {
        const body = await handler(url);
        return { ok: true, status: 200, json: async () => body } as Response;
      }
    }
    return { ok: true, status: 200, json: async () => ({}) } as Response;
  });
}

const RUN_ID = 'run-1';
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const SCHED = 'hourly-events';
const SAMPLE_NODE_ID = 'svc1.public.orders'; // used in freshRoutes mock data

function withRouter(initialState: unknown) {
  return (
    <MemoryRouter
      initialEntries={[
        { pathname: `/schedule/${SCHED}`, state: initialState },
      ]}
    >
      <Routes>
        <Route path="/schedule/:name" element={<DetailPage />} />
      </Routes>
    </MemoryRouter>
  );
}

beforeEach(() => {
  // Don't fake setInterval — DetailPage uses it for polling and the test
  // would hang. We just want to flush microtasks.
});
afterEach(() => {
  vi.restoreAllMocks();
});


function freshRoutes() {
  return {
    [`/api/runs/${RUN_ID}/graph`]: async () => ({
      nodes: [
        {
          node_id: SAMPLE_NODE_ID,
          node_type: 'dbt-model',
          schedule_name: SCHED,
          status: 'failed',
        },
      ],
      edges: [],
      run_promotion_seq: 7,
      latest_promotion_seq: 7,
    }),
    [`/api/schedules/${SCHED}/graph`]: async () => ({
      nodes: [
        { node_id: SAMPLE_NODE_ID, node_type: 'dbt-model', schedule_name: SCHED },
      ],
      edges: [],
    }),
    [`/api/runs/${RUN_ID}/tasks`]: async () => ({
      tasks: [
        {
          task_id: 't1',
          project_name: 'svc1',
          schema_name: 'public',
          table_name: 'orders',
          job_name: 'orders',
          status: 'failed',
          attempt: 0,
          max_retries: 0,
          created_at: null,
        },
      ],
    }),
    [`/api/runs/${RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
    [`/api/schedules/${SCHED}/runs`]: async () => ({ runs: [] }),
    [`/api/runs/${RUN_ID}/rerun`]: async () => ({ ok: true }),
    [`/api/runs/${RUN_ID}`]: async () => ({
      run_id: RUN_ID,
      schedule_name: SCHED,
      status: 'failed',
      created_at: null,
      started_at: null,
      completed_at: null,
      cancelled_at: null,
      cancelled_by: '',
    }),
  };
}

function failedRoutes() {
  return {
    ...freshRoutes(),
    [`/api/runs/${RUN_ID}`]: async () => ({
      run_id: RUN_ID,
      schedule_name: SCHED,
      status: 'failed',
      created_at: null,
      started_at: null,
      completed_at: null,
      cancelled_at: null,
      cancelled_by: '',
    }),
  };
}

// REBASE_PREVIEW is the preview the Rebase dialog shows before a rebase.
const REBASE_PREVIEW = {
  release_id: 'rel-7', promotion_seq: 7, total_nodes: 8, will_run: 4,
  failed_or_skipped: 4, new_nodes: 0, changed_upstream: 0, downstream: 0, inherited: 4,
  changed_nodes: [],
};

// rebaseFetch answers the rebase preview and the rebase POST by exact path —
// mockFetchSequence matches by substring in insertion order, so its
// `/api/runs/${RUN_ID}` route would otherwise answer both — and every
// other request from routes the way mockFetchSequence does.
function rebaseFetch(
  routes: Record<string, (url: string) => Promise<unknown>>,
  rebaseReply: { status: number; body: unknown } = { status: 200, body: {} },
) {
  return vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.toString();
    const path = url.split('?')[0];
    if (path === `/api/runs/${RUN_ID}/rebase-preview`) {
      return { ok: true, status: 200, json: async () => REBASE_PREVIEW } as Response;
    }
    if (path === `/api/runs/${RUN_ID}/rebase` && init?.method === 'POST') {
      const { status, body } = rebaseReply;
      return { ok: status >= 200 && status < 300, status, json: async () => body } as Response;
    }
    for (const [pattern, handler] of Object.entries(routes)) {
      if (url.includes(pattern)) {
        const body = await handler(url);
        return { ok: true, status: 200, json: async () => body } as Response;
      }
    }
    return { ok: true, status: 200, json: async () => ({}) } as Response;
  });
}

// staleRoutes is a failed latest run on release rel-6, one release behind the
// live release.
function staleRoutes() {
  return {
    ...failedRoutes(),
    [`/api/runs/${RUN_ID}/graph`]: async () => ({
      nodes: [{ node_id: SAMPLE_NODE_ID, node_type: 'dbt-model', schedule_name: SCHED, status: 'failed' }],
      edges: [],
      run_promotion_seq: 6,
      latest_promotion_seq: 7,
    }),
    [`/api/runs/${RUN_ID}`]: async () => ({
      run_id: RUN_ID,
      schedule_name: SCHED,
      status: 'failed',
      release_id: 'rel-6',
      created_at: null,
      started_at: null,
      completed_at: null,
      cancelled_at: null,
      cancelled_by: '',
    }),
  };
}

// withLatestStatus is routes with the latest run in another status.
function withLatestStatus(routes: ReturnType<typeof failedRoutes>, status: string) {
  const base = routes[`/api/runs/${RUN_ID}`];
  return {
    ...routes,
    [`/api/runs/${RUN_ID}`]: async () => ({ ...(await base()), status }),
  };
}

const actionButtons = () => Array.from(document.querySelectorAll('.page-action-row button'));
const rerunAction = () => screen.findByRole('button', { name: '↺ Rerun' });
const rebaseAction = () => screen.findByRole('button', { name: '↪ Rebase onto live release' });

// waitForLatestRun waits until the page has read the latest run's status and
// graph, which decide the two buttons.
async function waitForLatestRun(fetchMock: ReturnType<typeof vi.fn>) {
  await waitFor(() => {
    const calls = fetchMock.mock.calls.map(c => String(c[0]));
    expect(calls.some(u => u.endsWith(`/api/runs/${RUN_ID}`))).toBe(true);
    expect(calls.some(u => u.startsWith(`/api/runs/${RUN_ID}/graph`))).toBe(true);
  });
  await flushReads();
}

// submitRebase opens the Rebase dialog, waits for its preview and confirms.
async function submitRebase() {
  fireEvent.click(await rebaseAction());
  await screen.findByText('Will run');
  await waitFor(() => expect(screen.getByRole('button', { name: /^Rebase$/ })).toBeEnabled());
  fireEvent.click(screen.getByRole('button', { name: /^Rebase$/ }));
}

describe('DetailPage — Rerun and Rebase buttons', () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it('offers Rerun and Rebase onto live release after Start run, both enabled for a failed run behind the live release', async () => {
    const fetchMock = mockFetchSequence(staleRoutes());
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    expect(actionButtons().map(b => b.textContent)).toEqual(['▶ Start run', '↺ Rerun', '↪ Rebase onto live release']);
    expect(await rerunAction()).toBeEnabled();
    expect(await rebaseAction()).toBeEnabled();
    expect(await rerunAction()).toHaveClass('btn', 'btn--secondary');
    expect(await rebaseAction()).toHaveClass('btn', 'btn--secondary');
  });

  it('says why a run that failed without a failed task failed', async () => {
    const routes = failedRoutes();
    const base = routes[`/api/runs/${RUN_ID}`];
    routes[`/api/runs/${RUN_ID}`] = async (url: string) => {
      const body = (await base(url)) as Record<string, unknown>;
      return { ...body, failure_reason: 'stalled' };
    };
    vi.stubGlobal('fetch', mockFetchSequence(routes));

    render(withRouter({ last_run_id: RUN_ID }));

    expect(await screen.findByText('failed: stalled')).toBeInTheDocument();
  });

  it('greys out both, with the reason as hover title, when every node of the run succeeded', async () => {
    const fetchMock = mockFetchSequence(withLatestStatus(staleRoutes(), 'succeeded'));
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    expect(await rerunAction()).toBeDisabled();
    expect(await rerunAction()).toHaveAttribute('title', 'Nothing to rerun: every node of this run succeeded');
    expect(await rebaseAction()).toBeDisabled();
    expect(await rebaseAction()).toHaveAttribute('title', 'Nothing to rebase: every node of this run succeeded');
  });

  it('greys out both while a run is active', async () => {
    const fetchMock = mockFetchSequence(withLatestStatus(staleRoutes(), 'running'));
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    expect(await rerunAction()).toHaveAttribute('title', 'A run is already active');
    expect(await rerunAction()).toBeDisabled();
    expect(await rebaseAction()).toHaveAttribute('title', 'A run is already active');
    expect(await rebaseAction()).toBeDisabled();
  });

  it('greys out Rebase only when the run is already on the live release', async () => {
    const fetchMock = mockFetchSequence(failedRoutes());
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    expect(await rerunAction()).toBeEnabled();
    expect(await rebaseAction()).toBeDisabled();
    expect(await rebaseAction()).toHaveAttribute('title', 'This run is already on the live release');
  });

  it('greys out both for a failed past run that a newer run came after', async () => {
    const OLDER = 'older-run';
    const routes = {
      [`/api/runs/${OLDER}/tasks`]: async () => ({ tasks: [], total_count: 0 }),
      [`/api/runs/${OLDER}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
      [`/api/runs/${OLDER}/graph`]: async () => ({ nodes: [], edges: [], run_promotion_seq: 5, latest_promotion_seq: 7 }),
      ...withLatestStatus(staleRoutes(), 'succeeded'),
      [`/api/schedules/${SCHED}/runs`]: async () => ({
        runs: [{
          run_id: OLDER, schedule_name: SCHED, status: 'failed',
          created_at: '2026-11-01T10:00:00Z', completed_at: '2026-11-01T10:05:00Z',
        }],
        total_count: 1,
      }),
    };
    const fetchMock = mockFetchSequence(routes);
    vi.stubGlobal('fetch', fetchMock);
    const { container } = render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
    await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(1));
    fireEvent.click(container.querySelectorAll('.run-row')[0]);
    await screen.findByText(/Viewing the past run from/);

    expect(await rerunAction()).toBeDisabled();
    expect(await rerunAction()).toHaveAttribute('title', 'A newer run has ended. Rerun only the latest run');
    expect(await rebaseAction()).toBeDisabled();
    expect(await rebaseAction()).toHaveAttribute('title', 'A newer run has ended. Rebase only the latest run');
  });

  it('opens the Rerun dialog on the run\'s release, posts the rerun, and turns Rerun green', async () => {
    const fetchMock = mockFetchSequence(staleRoutes());
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    fireEvent.click(await rerunAction());
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Rerun this run')).toBeInTheDocument();
    expect(within(dialog).getByText('On release rel-6, the release this run ran on.')).toBeInTheDocument();
    // The dialog lists the run's tasks once its read of them answers, and
    // keeps Rerun disabled until then.
    expect(await within(dialog).findByText('public.orders')).toBeInTheDocument();
    const rerun = within(dialog).getByRole('button', { name: /^Rerun$/ });
    await waitFor(() => expect(rerun).toBeEnabled());
    fireEvent.click(rerun);

    await waitFor(() => {
      const calls = fetchMock.mock.calls as unknown as [string, RequestInit?][];
      const rerunCall = calls.find(c => String(c[0]) === `/api/runs/${RUN_ID}/rerun`);
      expect(rerunCall).toBeDefined();
      expect(rerunCall![1]).toMatchObject({ method: 'POST' });
      expect(JSON.parse(String(rerunCall![1]!.body))).toEqual({ request_id: expect.stringMatching(UUID) });
    });
    const success = await screen.findByRole('button', { name: 'Reran' });
    expect(success).toHaveClass('is-success');
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('opens the Rebase dialog, rebases on the previewed release, and turns Rebase green', async () => {
    const fetchMock = rebaseFetch(staleRoutes());
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    await submitRebase();

    await waitFor(() => {
      const calls = fetchMock.mock.calls as unknown as [string, RequestInit?][];
      const rebaseCall = calls.find(c => c[0] === `/api/runs/${RUN_ID}/rebase`);
      expect(rebaseCall).toBeDefined();
      expect(rebaseCall![1]).toMatchObject({ method: 'POST' });
      expect(JSON.parse(String(rebaseCall![1]!.body))).toEqual({
        request_id: expect.stringMatching(UUID),
        include_changed_upstream: true,
        expected_release_id: 'rel-7',
      });
    });
    const success = await screen.findByRole('button', { name: 'Rebased' });
    expect(success).toHaveClass('is-success');
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('keeps a refused rebase inside the dialog and leaves the page without an error strip', async () => {
    const fetchMock = rebaseFetch(staleRoutes(), { status: 409, body: { error: 'schedule already has an active run' } });
    vi.stubGlobal('fetch', fetchMock);
    render(withRouter({ last_run_id: RUN_ID }));
    await waitForLatestRun(fetchMock);

    await submitRebase();

    const strip = (await screen.findByText('schedule already has an active run')).closest('.info-strip--error');
    expect(strip).toBeTruthy();
    expect(strip!.closest('[role="dialog"]')).toBeTruthy();
    expect(screen.getAllByText('schedule already has an active run')).toHaveLength(1);
    expect(await rebaseAction()).not.toHaveClass('is-success');
  });
});

describe('DetailPage — Start run topbar button', () => {
  it('renders Start run in the topbar and POSTs /api/schedules/:name/manual-run', async () => {
    const fetchMock = mockFetchSequence({
      ...failedRoutes(),
      [`/api/schedules/${SCHED}/manual-run`]: async () => ({ run_id: 'new-id' }),
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    const btn = await screen.findByRole('button', { name: /^▶ Start run$/ });
    fireEvent.click(btn);

    await waitFor(() => {
      const calls = fetchMock.mock.calls as unknown as [string, RequestInit?][];
      const startCall = calls.find(c => String(c[0]).includes(`/api/schedules/${SCHED}/manual-run`));
      expect(startCall).toBeDefined();
      expect(startCall![1]).toMatchObject({ method: 'POST' });
    });
  });

  it('DetailPage manual run: the body carries a request id, and a press after a timeout sends it again', async () => {
    const ids: string[] = [];
    const routes = mockFetchSequence(failedRoutes());
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input).includes(`/api/schedules/${SCHED}/manual-run`)) {
        ids.push(JSON.parse(String(init?.body)).request_id);
        if (ids.length === 1) throw new Error('timeout');
        return { ok: true, status: 200, json: async () => ({ run_id: 'new-id' }) } as Response;
      }
      return routes(input);
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));
    await screen.findByText('Request failed — please try again');
    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[0]).toMatch(UUID);
    expect(ids[1]).toBe(ids[0]);
  });

  it('DetailPage manual run: a press hours after an unanswered one, with no newer run observed, is a retry with the same id', async () => {
    const ids: string[] = [];
    const routes = mockFetchSequence(failedRoutes());
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input).includes(`/api/schedules/${SCHED}/manual-run`)) {
        ids.push(JSON.parse(String(init?.body)).request_id);
        if (ids.length === 1) throw new Error('timeout');
        return { ok: true, status: 200, json: async () => ({ run_id: 'new-id' }) } as Response;
      }
      return routes(input);
    }));
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      render(withRouter({ last_run_id: RUN_ID }));

      fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));
      await screen.findByText('Request failed — please try again');
      vi.setSystemTime(Date.now() + 6 * 60 * 60 * 1000);
      fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

      await waitFor(() => expect(ids).toHaveLength(2));
      expect(ids[1]).toBe(ids[0]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('DetailPage manual run: a press after the page arrives at the schedule again and reads a newer run is a new action', async () => {
    const ids: string[] = [];
    const routes = mockFetchSequence({
      ...failedRoutes(),
      '/api/runs/run-2/graph': async () => ({ nodes: [], edges: [] }),
      '/api/runs/run-2/tasks': async () => ({ tasks: [] }),
      '/api/runs/run-2/attempts': async () => ({ attempts: [], total_count: 0 }),
      '/api/runs/run-2': async () => ({ run_id: 'run-2', schedule_name: SCHED, status: 'succeeded' }),
    });
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input).includes(`/api/schedules/${SCHED}/manual-run`)) {
        ids.push(JSON.parse(String(init?.body)).request_id);
        if (ids.length === 1) throw new Error('timeout');
        return { ok: true, status: 200, json: async () => ({ run_id: 'new-id' }) } as Response;
      }
      return routes(input);
    }));
    // Moves between schedules without leaving the page, the way a link to
    // another schedule does, so the page keeps its request id.
    function Nav() {
      const navigate = useNavigate();
      return (
        <>
          <button onClick={() => navigate('/schedule/other', { state: { last_run_id: null } })}>to other</button>
          <button onClick={() => navigate(`/schedule/${SCHED}`, { state: { last_run_id: 'run-2' } })}>back</button>
        </>
      );
    }
    render(
      <MemoryRouter initialEntries={[{ pathname: `/schedule/${SCHED}`, state: { last_run_id: RUN_ID } }]}>
        <Nav />
        <Routes>
          <Route path="/schedule/:name" element={<DetailPage />} />
        </Routes>
      </MemoryRouter>,
    );

    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));
    await screen.findByText('Request failed — please try again');
    fireEvent.click(screen.getByRole('button', { name: 'to other' }));
    // Arriving at the schedule again reads its newest run, the one the
    // unanswered press made.
    fireEvent.click(screen.getByRole('button', { name: 'back' }));
    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toMatch(UUID);
    expect(ids[1]).not.toBe(ids[0]);
  });

  it('DetailPage manual run: a press made while the schedule list is still loading adopts the run the list then names', async () => {
    const ids: string[] = [];
    const routes = mockFetchSequence(failedRoutes());
    let answerList: (body: unknown) => void = () => {};
    const list = new Promise<unknown>((resolve) => { answerList = resolve; });
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input) === '/api/schedules') {
        const body = await list;
        return { ok: true, status: 200, json: async () => body } as Response;
      }
      if (String(input).includes(`/api/schedules/${SCHED}/manual-run`)) {
        ids.push(JSON.parse(String(init?.body)).request_id);
        if (ids.length === 1) throw new Error('timeout');
        return { ok: true, status: 200, json: async () => ({ run_id: 'new-id' }) } as Response;
      }
      return routes(input);
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter(null));

    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));
    await screen.findByText('Request failed — please try again');
    // The list names the schedule's newest run, which may be the one the
    // unanswered press made.
    answerList({ schedules: [{ schedule_name: SCHED, last_run_id: RUN_ID }] });
    await waitFor(() => expect(fetchMock.mock.calls.some(([u]) => String(u) === `/api/runs/${RUN_ID}`)).toBe(true));
    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);
  });

  it('DetailPage manual run: a failed read of the schedule list is not a schedule that never ran', async () => {
    const ids: string[] = [];
    const routes = mockFetchSequence(failedRoutes());
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input) === '/api/schedules') throw new Error('network down');
      if (String(input).includes(`/api/schedules/${SCHED}/manual-run`)) {
        ids.push(JSON.parse(String(init?.body)).request_id);
        if (ids.length === 1) throw new Error('timeout');
        return { ok: true, status: 200, json: async () => ({ run_id: 'new-id' }) } as Response;
      }
      return routes(input);
    }));
    function Nav() {
      const navigate = useNavigate();
      return (
        <>
          <button onClick={() => navigate('/schedule/other', { state: { last_run_id: null } })}>to other</button>
          <button onClick={() => navigate(`/schedule/${SCHED}`, { state: { last_run_id: RUN_ID } })}>back</button>
        </>
      );
    }
    render(
      <MemoryRouter initialEntries={[`/schedule/${SCHED}`]}>
        <Nav />
        <Routes>
          <Route path="/schedule/:name" element={<DetailPage />} />
        </Routes>
      </MemoryRouter>,
    );

    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));
    await screen.findByText('Request failed — please try again');
    fireEvent.click(screen.getByRole('button', { name: 'to other' }));
    // Arriving again names the schedule's newest run: the page did not know
    // what the schedule showed when the unanswered press was made.
    fireEvent.click(screen.getByRole('button', { name: 'back' }));
    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);
  });

  it('disables the topbar Start run button while a run is live', async () => {
    // Use freshRoutes() but override the scheduler endpoint to return a
    // non-terminal status so liveRunExists becomes true.
    const fetchMock = mockFetchSequence({
      ...freshRoutes(),
      [`/api/runs/${RUN_ID}`]: async () => ({
        run_id: RUN_ID,
        schedule_name: SCHED,
        status: 'running',
        created_at: null,
        started_at: null,
        completed_at: null,
        cancelled_at: null,
        cancelled_by: '',
      }),
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    // Wait for scheduler fetch to land so liveRunExists is computed.
    await waitFor(() => {
      const calls = fetchMock.mock.calls.map(c => String(c[0]));
      expect(calls.some(u => u.includes(`/api/runs/${RUN_ID}`))).toBe(true);
    });
    const btn = await screen.findByRole('button', { name: /^▶ Start run$/ });
    expect(btn).toBeDisabled();
  });

  it('uses .btn .btn--secondary classes and no bespoke run-button class', async () => {
    const fetchMock = mockFetchSequence(failedRoutes());
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    const btn = await screen.findByRole('button', { name: /^▶ Start run$/ });
    expect(btn.className).toContain('btn');
    expect(btn.className).toContain('btn--secondary');
    expect(btn.className).not.toMatch(/-run-btn/);
  });
});

// The Selected node card and its "Open node detail" link belong to the
// node-level dependency graph, which the Run view does not carry (the Run tab
// is status-first). That graph and its card live on the topology-catalog
// (latest) view; the card is covered against that view in
// detail-page-selected-node-card.test.tsx.

describe('DetailPage — Start run success cue', () => {
  it('turns the Start run button green and relabels on success', async () => {
    const fetchMock = mockFetchSequence({
      ...freshRoutes(),
      [`/api/schedules/${SCHED}/manual-run`]: async () => ({ ok: true }),
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    const startBtn = await screen.findByRole('button', { name: /^▶ Start run$/ });
    fireEvent.click(startBtn);

    const success = await screen.findByRole('button', { name: /^Started$/ });
    expect(success.className).toContain('is-success');
  });
});

describe('DetailPage — page structure (Task 5 migration)', () => {
  it('wraps in .page and .page-header; .detail-page and .detail-topbar are gone', async () => {
    const fetchMock = mockFetchSequence(failedRoutes());
    vi.stubGlobal('fetch', fetchMock);

    const { container } = render(withRouter({ last_run_id: RUN_ID }));

    // Wait for initial render
    await screen.findByRole('button', { name: /^▶ Start run$/ });

    expect(container.querySelector('.page')).toBeTruthy();
    expect(container.querySelector('.page-header')).toBeTruthy();
    expect(container.querySelector('.detail-page')).toBeNull();
    expect(container.querySelector('.detail-topbar')).toBeNull();
  });

  it('start error renders as .info-strip--error, not as an inline sibling of the button', async () => {
    const fetchMock = mockFetchSequence({
      ...failedRoutes(),
      [`/api/schedules/${SCHED}/manual-run`]: async () => {
        throw new Error('network failure');
      },
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    const errorEl = await screen.findByText(/Request failed — please try again/);
    expect(errorEl.closest('.info-strip--error')).toBeTruthy();
    // Confirm it is NOT a sibling inside .page-action-row
    expect(errorEl.closest('.page-action-row')).toBeNull();
  });
});

function withRouterAt(initialPath: string) {
  return (
    <MemoryRouter initialEntries={[initialPath]}>
      <Routes>
        <Route path="/schedule/:name" element={<DetailPage />} />
        <Route path="/schedule/:name/latest" element={<DetailPage mode="latest" />} />
      </Routes>
    </MemoryRouter>
  );
}

describe('DetailPage — page tabs (Run / Past runs)', () => {
  beforeEach(() => { vi.stubGlobal('fetch', mockFetchSequence(freshRoutes())); });
  afterEach(() => { vi.unstubAllGlobals(); });

  it('defaults to the Run tab on /schedule/:name', async () => {
    render(withRouterAt(`/schedule/${SCHED}`));
    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /^run$/i })).toHaveClass('tabs__tab--active');
    });
    expect(screen.queryByRole('tab', { name: /topology/i })).toBeNull(); // Topology is a homepage tab only
    expect(screen.getByRole('tab', { name: /past runs/i })).not.toHaveClass('tabs__tab--active');
  });

  it('selects the Past Runs panel when ?panel=runs is in the URL', async () => {
    render(withRouterAt(`/schedule/${SCHED}?panel=runs`));
    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /past runs/i })).toHaveClass('tabs__tab--active');
    });
  });

  it('has no Topology tab and falls back to Run for the old ?panel=topology URL', async () => {
    render(withRouterAt(`/schedule/${SCHED}?panel=topology`));
    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /^run$/i })).toHaveClass('tabs__tab--active');
    });
    expect(screen.queryByRole('tab', { name: /topology/i })).toBeNull();
  });

  it('falls back to Run when ?panel is unknown', async () => {
    render(withRouterAt(`/schedule/${SCHED}?panel=garbage`));
    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /^run$/i })).toHaveClass('tabs__tab--active');
    });
  });

  it('does not render panel tabs on /schedule/:name/latest (latest mode shows section header instead)', async () => {
    const { container } = render(withRouterAt(`/schedule/${SCHED}/latest`));
    await waitFor(() => {
      expect(container.querySelector('.tabs--panel')).toBeNull();
      expect(screen.queryByRole('tab', { name: /nodes/i })).toBeNull();
    });
  });

  it('does not render two separate detail-nodes-card and detail-runs-card sections anymore', async () => {
    const { container } = render(withRouterAt(`/schedule/${SCHED}`));
    await waitFor(() => {
      expect(container.querySelectorAll('.detail-nodes-card')).toHaveLength(0);
      expect(container.querySelectorAll('.detail-runs-card')).toHaveLength(0);
    });
  });
});

const LATEST_SCHED = 'topology-only';
const LATEST_RUN_ID = 'past-run-1';

function withLatestRouter() {
  return (
    <MemoryRouter initialEntries={[`/schedule/${LATEST_SCHED}/latest`]}>
      <Routes>
        <Route path="/schedule/:name/latest" element={<DetailPage mode="latest" />} />
      </Routes>
    </MemoryRouter>
  );
}

function latestRoutes() {
  return {
    [`/api/schedules/${LATEST_SCHED}/graph`]: async () => ({
      nodes: [
        { node_id: 'svc.sch.a', node_type: 'dbt-model', schedule_name: LATEST_SCHED },
      ],
      edges: [],
      promotion_seq: 5,
    }),
    [`/api/schedules/${LATEST_SCHED}/runs`]: async () => ({
      runs: [
        {
          run_id: LATEST_RUN_ID,
          schedule_name: LATEST_SCHED,
          status: 'succeeded',
          created_at: '2026-05-26T11:39:00Z',
          completed_at: '2026-05-26T11:40:00Z',
        },
      ],
    }),
    '/api/schedules': async () => ({
      schedules: [{ schedule_name: LATEST_SCHED, last_run_id: LATEST_RUN_ID }],
    }),
    [`/api/runs/${LATEST_RUN_ID}/graph`]: async () => ({
      nodes: [
        { node_id: 'svc.sch.a', node_type: 'dbt-model', schedule_name: LATEST_SCHED, status: 'succeeded' },
      ],
      edges: [],
      run_promotion_seq: 4,
      latest_promotion_seq: 5,
    }),
    [`/api/runs/${LATEST_RUN_ID}`]: async () => ({
      run_id: LATEST_RUN_ID,
      schedule_name: LATEST_SCHED,
      status: 'succeeded',
      created_at: null,
      started_at: null,
      completed_at: null,
      cancelled_at: null,
      cancelled_by: '',
    }),
    [`/api/runs/${LATEST_RUN_ID}/tasks`]: async () => ({
      tasks: [
        {
          task_id: 't1',
          project_name: 'svc',
          schema_name: 'sch',
          table_name: 'a',
          job_name: '',
          status: 'succeeded',
          attempt: 0,
          max_retries: 0,
          created_at: null,
        },
      ],
    }),
    [`/api/runs/${LATEST_RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
  };
}

describe('DetailPage in latest mode', () => {
  it('renders a Past Runs section header and no panel tab strip', async () => {
    const fetchMock = mockFetchSequence(latestRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withLatestRouter());
      await waitFor(() => {
        const titles = container.querySelectorAll('.section-header__title');
        expect(Array.from(titles).some(el => el.textContent === 'Past Runs')).toBe(true);
      });
      expect(container.querySelector('.tabs--panel')).toBeNull();
      expect(screen.queryByRole('tab', { name: /nodes/i })).toBeNull();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('shows the catalog badge regardless of past runs', async () => {
    const fetchMock = mockFetchSequence(latestRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      render(withLatestRouter());
      await waitFor(() => {
        expect(screen.getByText('catalog')).toBeInTheDocument();
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('does not poll /tasks or /attempts in latest mode', async () => {
    const fetchMock = mockFetchSequence(latestRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      render(withLatestRouter());
      await waitFor(() => screen.getByText('catalog'));
      const urls = fetchMock.mock.calls.map(c => String(c[0]));
      // fetchAllPages appends ?limit=&offset=, so the patterns are not
      // end-anchored: an anchored one could never match a paged request.
      expect(urls.some(u => /\/api\/runs\/[^/]+\/tasks/.test(u))).toBe(false);
      expect(urls.some(u => /\/api\/runs\/[^/]+\/attempts/.test(u))).toBe(false);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('labels the header with the live promotion seq', async () => {
    const fetchMock = mockFetchSequence(latestRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      render(withLatestRouter());
      const chip = await screen.findByLabelText('live promotion seq');
      expect(chip).toHaveTextContent('promotion 5');
      expect(chip.closest('.info-strip--info')).toBeInTheDocument();
      expect(screen.queryByText(/topology v/)).toBeNull();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('DetailPage in latest mode — following a run to its end', () => {
  const NEW_RUN = 'latest-new-run';
  const runOf = (id: string, status: string) => ({
    run_id: id, schedule_name: LATEST_SCHED, status,
    created_at: '2026-05-26T12:00:00Z', started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
  });

  // A schedule whose last run is `state.lastRunId`, with the statuses and the
  // Past runs list the state holds.
  function schedule(initial: { lastRunId: string; lastRunStatus: string }) {
    const state = {
      lastRunId: initial.lastRunId,
      lastRunStatus: initial.lastRunStatus,
      newRunStatus: 'running',
      statusFails: false,
      statusReads: 0,
      pastRuns: [] as unknown[],
      runsReads: 0,
    };
    const readStatus = (id: string, status: () => string) => async () => {
      state.statusReads += 1;
      if (state.statusFails) throw new Error('no answer');
      return runOf(id, status());
    };
    const fetchMock = mockFetchSequence({
      [`/api/schedules/${LATEST_SCHED}/manual-run`]: async () => {
        state.lastRunId = NEW_RUN;
        return { run_id: NEW_RUN };
      },
      [`/api/runs/${NEW_RUN}/graph`]: async () => ({ nodes: [], edges: [], run_promotion_seq: 5, latest_promotion_seq: 5 }),
      [`/api/runs/${NEW_RUN}`]: readStatus(NEW_RUN, () => state.newRunStatus),
      ...latestRoutes(),
      [`/api/runs/${LATEST_RUN_ID}`]: readStatus(LATEST_RUN_ID, () => state.lastRunStatus),
      [`/api/schedules/${LATEST_SCHED}/runs`]: async () => {
        state.runsReads += 1;
        return { runs: state.pastRuns, total_count: state.pastRuns.length };
      },
      '/api/schedules': async () => ({
        schedules: [{ schedule_name: LATEST_SCHED, last_run_id: state.lastRunId }],
      }),
    });
    vi.stubGlobal('fetch', fetchMock);
    return { state, fetchMock };
  }
  const useFakeInterval = () => vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  const nextPoll = () => act(async () => { await vi.advanceTimersByTimeAsync(5000); });
  const startButton = () => screen.getByRole('button', { name: /Start run/ });

  afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers(); });

  it('shows the end of a run it started, without a reload', async () => {
    useFakeInterval();
    const { state } = schedule({ lastRunId: LATEST_RUN_ID, lastRunStatus: 'succeeded' });
    render(withLatestRouter());
    await waitFor(() => expect(startButton()).not.toBeDisabled());

    fireEvent.click(startButton());
    await screen.findByText(/Current run/);

    state.newRunStatus = 'failed';
    await nextPoll();

    await waitFor(() => expect(screen.queryByText(/Current run/)).toBeNull());
    expect(screen.getByText('failed')).toBeInTheDocument();
  });

  it('frees Start run and reads Past runs again when the run it arrived at ends', async () => {
    useFakeInterval();
    const { state } = schedule({ lastRunId: LATEST_RUN_ID, lastRunStatus: 'running' });
    render(withLatestRouter());
    await screen.findByText(/Current run/);
    expect(startButton()).toBeDisabled();
    const runsReadsWhileRunning = state.runsReads;

    state.lastRunStatus = 'succeeded';
    state.pastRuns = [runOf(LATEST_RUN_ID, 'succeeded')];
    await nextPoll();

    await waitFor(() => expect(startButton()).not.toBeDisabled());
    expect(screen.queryByText(/Current run/)).toBeNull();
    await waitFor(() => expect(state.runsReads).toBeGreaterThan(runsReadsWhileRunning));
  });

  it('stops reading the status once the run has ended', async () => {
    useFakeInterval();
    const { state } = schedule({ lastRunId: LATEST_RUN_ID, lastRunStatus: 'running' });
    render(withLatestRouter());
    await screen.findByText(/Current run/);

    state.lastRunStatus = 'succeeded';
    await nextPoll();
    await waitFor(() => expect(screen.queryByText(/Current run/)).toBeNull());
    const readsAtTheEnd = state.statusReads;

    await nextPoll();
    await nextPoll();
    expect(state.statusReads).toBe(readsAtTheEnd);
  });

  it('reads no tasks or attempts while it follows a run', async () => {
    useFakeInterval();
    const { fetchMock } = schedule({ lastRunId: LATEST_RUN_ID, lastRunStatus: 'running' });
    render(withLatestRouter());
    await screen.findByText(/Current run/);

    await nextPoll();
    await nextPoll();

    const urls = fetchMock.mock.calls.map(c => String(c[0]));
    expect(urls.some(u => /\/api\/runs\/[^/]+\/(tasks|attempts)/.test(u))).toBe(false);
  });

  it('says a status read failed, keeps trying, and shows the end once a read lands', async () => {
    useFakeInterval();
    const { state } = schedule({ lastRunId: LATEST_RUN_ID, lastRunStatus: 'running' });
    render(withLatestRouter());
    await screen.findByText(/Current run/);

    state.statusFails = true;
    await nextPoll();
    await screen.findByText(/Can.t read the latest data/);

    state.statusFails = false;
    state.lastRunStatus = 'succeeded';
    await nextPoll();
    await waitFor(() => expect(screen.queryByText(/Can.t read the latest data/)).toBeNull());
    await waitFor(() => expect(screen.queryByText(/Current run/)).toBeNull());
  });

  it('follows the live run to its end while a past run is chosen', async () => {
    useFakeInterval();
    const { state } = schedule({ lastRunId: LATEST_RUN_ID, lastRunStatus: 'running' });
    state.pastRuns = [runOf('an-older-run', 'succeeded')];
    const { container } = render(withLatestRouter());
    await screen.findByText(/Current run/);

    await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(2));
    fireEvent.click(container.querySelectorAll('.run-row')[1]);
    await screen.findByText(/Viewing the past run from/);
    expect(screen.getByRole('button', { name: 'Return to live run' })).toBeInTheDocument();

    state.lastRunStatus = 'succeeded';
    await nextPoll();
    await waitFor(() => expect(screen.queryByText(/Current run/)).toBeNull());
    expect(screen.getByRole('button', { name: 'Back to latest run' })).toBeInTheDocument();
    expect(screen.getByText(/Viewing the past run from/)).toBeInTheDocument();
  });
});

describe('DetailPage in latest mode — Past Runs paging', () => {
  const TOTAL_RUNS = 25;

  // Serves the requested page of a TOTAL_RUNS-long history, newest first. Run
  // 0 failed; every other run succeeded.
  function pagedRunsRoutes() {
    return {
      ...latestRoutes(),
      [`/api/schedules/${LATEST_SCHED}/runs`]: async (url: string) => {
        const params = new URL(url, 'http://x').searchParams;
        const limit = Number(params.get('limit'));
        const offset = Number(params.get('offset'));
        const ids = Array.from({ length: TOTAL_RUNS }, (_, i) => i).slice(offset, offset + limit);
        return {
          runs: ids.map(i => ({
            run_id: `hist-run-${i}`,
            schedule_name: LATEST_SCHED,
            status: i === 0 ? 'failed' : 'succeeded',
            created_at: '2026-05-26T11:39:00Z',
            completed_at: '2026-05-26T11:40:00Z',
            failure_reason: i === 0 ? 'stalled' : null,
          })),
          total_count: TOTAL_RUNS,
        };
      },
      '/api/runs/hist-run-0/graph': async () => ({
        nodes: [{ node_id: 'svc.sch.a', node_type: 'dbt-model', schedule_name: LATEST_SCHED, status: 'failed' }],
        edges: [],
        run_promotion_seq: 4,
        latest_promotion_seq: 5,
      }),
    };
  }

  it('loads the first page, shows the true total and pages with Older and Newer', async () => {
    const fetchMock = mockFetchSequence(pagedRunsRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withLatestRouter());

      await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(10));
      expect(container.querySelector('.section-header__count')).toHaveTextContent(String(TOTAL_RUNS));
      expect(screen.getByText('1–10 of 25')).toBeInTheDocument();
      const runUrls = () => fetchMock.mock.calls.map(c => String(c[0])).filter(u => /\/runs\?/.test(u));
      expect(runUrls()[0]).toContain('limit=10&offset=0');

      fireEvent.click(screen.getByRole('button', { name: 'Older' }));
      await screen.findByText('11–20 of 25');
      expect(runUrls().some(u => u.includes('offset=10'))).toBe(true);

      fireEvent.click(screen.getByRole('button', { name: 'Newer' }));
      await screen.findByText('1–10 of 25');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('keeps describing a selected run after paging away from its page', async () => {
    const fetchMock = mockFetchSequence(pagedRunsRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withLatestRouter());
      await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(10));

      // The first row is the failed run 0.
      fireEvent.click(container.querySelectorAll('.run-row')[0]);
      await waitFor(() => expect(container.querySelector('.pill')).toHaveTextContent(/failed/i));

      fireEvent.click(screen.getByRole('button', { name: 'Older' }));
      await screen.findByText('11–20 of 25');

      expect(container.querySelector('.pill')).toHaveTextContent(/failed/i);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('hides the pager when the history fits on one page', async () => {
    const fetchMock = mockFetchSequence({
      ...latestRoutes(),
      [`/api/schedules/${LATEST_SCHED}/runs`]: async () => ({ runs: [], total_count: 3 }),
    });
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withLatestRouter());
      await waitFor(() => expect(container.querySelector('.section-header__count')).toHaveTextContent('3'));
      expect(screen.queryByRole('button', { name: 'Older' })).toBeNull();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('DetailPage — Run tab polling', () => {
  // Only setInterval is faked: the page polls through it, while waitFor and
  // the mocked fetches keep running on real timers and microtasks.
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  const schedulerAt = (id: string, status: string) => ({
    run_id: id, schedule_name: SCHED, status,
    created_at: null, started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
  });
  const taskAt = (status: string) => ({
    tasks: [{
      task_id: 't1', project_name: 'svc1', schema_name: 'public', table_name: 'orders',
      job_name: 'orders', status, attempt: 0, max_retries: 0, created_at: null,
    }],
  });
  const attemptAt = (status: string) => ({
    total_count: 1,
    attempts: [{
      task_id: 't1', attempt: 0, job_name: 'orders', status,
      failure_class: null, failure_reason: null,
      dispatched_at: null, queued_at: null, started_at: null, finished_at: null,
      execution_seconds: null, error_message: null, log_s3_key: null, run_results_uri: null,
    } satisfies TaskAttempt],
  });
  const rowStatus = () => screen.getByText('orders').closest('tr')?.querySelector('.pill-sm')?.textContent;
  const callsTo = (fetchMock: ReturnType<typeof vi.fn>, path: string) =>
    fetchMock.mock.calls.map(c => String(c[0])).filter(u => u.startsWith(path)).length;

  it('reads the tasks and attempts once more after the poll that sees the run end', async () => {
    // The run ends between the poll's row reads and its scheduler read: that
    // poll sees the run succeeded but rows that still say running. Only a
    // read after it returns the settled rows.
    let ended = false;
    let staleTasks = true;
    let staleAttempts = true;
    const fetchMock = mockFetchSequence({
      ...freshRoutes(),
      [`/api/runs/${RUN_ID}/tasks`]: async () => {
        if (ended && !staleTasks) return taskAt('succeeded');
        if (ended) staleTasks = false;
        return taskAt('running');
      },
      [`/api/runs/${RUN_ID}/attempts`]: async () => {
        if (ended && !staleAttempts) return attemptAt('succeeded');
        if (ended) staleAttempts = false;
        return attemptAt('running');
      },
      [`/api/runs/${RUN_ID}`]: async () => schedulerAt(RUN_ID, ended ? 'succeeded' : 'running'),
    });
    vi.stubGlobal('fetch', fetchMock);
    try {
      render(withRouter({ last_run_id: RUN_ID }));
      await waitFor(() => expect(rowStatus()).toBe('running'));
      const before = callsTo(fetchMock, `/api/runs/${RUN_ID}/tasks`);

      ended = true;
      await vi.advanceTimersByTimeAsync(5000);

      await waitFor(() => expect(rowStatus()).toBe('succeeded'));
      expect(callsTo(fetchMock, `/api/runs/${RUN_ID}/tasks`)).toBe(before + 2);

      // The run is terminal: the poll has stopped.
      await vi.advanceTimersByTimeAsync(15000);
      expect(callsTo(fetchMock, `/api/runs/${RUN_ID}/tasks`)).toBe(before + 2);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('does not poll a selected past run', async () => {
    const OLD_RUN_ID = 'run-old';
    const fetchMock = mockFetchSequence({
      ...freshRoutes(),
      [`/api/runs/${RUN_ID}/tasks`]: async () => taskAt('running'),
      [`/api/runs/${RUN_ID}`]: async () => schedulerAt(RUN_ID, 'running'),
      [`/api/schedules/${SCHED}/runs`]: async () => ({
        runs: [
          { run_id: OLD_RUN_ID, schedule_name: SCHED, status: 'failed', created_at: '2026-09-01T10:00:00Z', completed_at: '2026-09-01T10:05:00Z' },
        ],
      }),
      [`/api/runs/${OLD_RUN_ID}/graph`]: async () => ({ nodes: [], edges: [], run_promotion_seq: 6, latest_promotion_seq: 7 }),
      [`/api/runs/${OLD_RUN_ID}/tasks`]: async () => ({
        total_count: 1,
        tasks: [{
          task_id: 'old-t1', project_name: 'svc1', schema_name: 'public', table_name: 'old_orders',
          job_name: '', status: 'failed', attempt: 0, max_retries: 0, created_at: null,
        }],
      }),
      [`/api/runs/${OLD_RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
    });
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('orders')).toBeInTheDocument();

      // The live run heads the list; the past run follows it.
      fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
      await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(2));
      fireEvent.click(container.querySelectorAll('.run-row')[1]);
      fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));
      expect(await screen.findByText('old_orders')).toBeInTheDocument();

      const rowReads = () => [
        callsTo(fetchMock, `/api/runs/${OLD_RUN_ID}/tasks`),
        callsTo(fetchMock, `/api/runs/${OLD_RUN_ID}/attempts`),
        callsTo(fetchMock, `/api/runs/${RUN_ID}/tasks`),
        callsTo(fetchMock, `/api/runs/${RUN_ID}/attempts`),
      ];
      const before = rowReads();
      expect(before.slice(0, 2)).toEqual([1, 1]);

      await vi.advanceTimersByTimeAsync(15000);
      expect(rowReads()).toEqual(before);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('DetailPage — header drift chip', () => {
  it('shows how many releases the live run is behind the live topology', async () => {
    const routes = {
      ...failedRoutes(),
      [`/api/runs/${RUN_ID}/graph`]: async () => ({
        nodes: [
          { node_id: SAMPLE_NODE_ID, node_type: 'dbt-model', schedule_name: SCHED, status: 'failed' },
        ],
        edges: [],
        run_promotion_seq: 4,
        latest_promotion_seq: 6,
      }),
    };
    vi.stubGlobal('fetch', mockFetchSequence(routes));
    try {
      render(withRouter({ last_run_id: RUN_ID }));
      const chip = await screen.findByText('source 2 releases behind latest');
      expect(chip.closest('.info-strip--warning')).toBeInTheDocument();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('DetailPage — attempts pagination regression', () => {
  // The attempts endpoint pages at 200 rows. Regression: DetailPage once
  // issued a single raw fetch and silently dropped every row past 200. This
  // fixture serves 412 attempts across three pages (200/200/12) in run-controller's
  // (task_id, attempt) order: t1's attempts 0..400 fill indices 0..400 and a
  // second task fills the rest, so t1's highest-numbered attempt — the one
  // its row reads — sits at index 400, deep into the third page. A mock that
  // ignored `offset` would defeat this test, so the handler slices the full
  // list by the requested offset/limit.
  const TOTAL_ATTEMPTS = 412;
  const LATEST_INDEX = 400;
  const LATEST_ERROR_MESSAGE = 'DISTINCT_ERROR_BEYOND_PAGE_1';
  const LATEST_LOG_S3_KEY = 'logs/task-t1-attempt-400.log';

  function buildAttempts(): TaskAttempt[] {
    const rows: TaskAttempt[] = [];
    for (let i = 0; i < TOTAL_ATTEMPTS; i++) {
      const isT1 = i <= LATEST_INDEX;
      rows.push({
        task_id: isT1 ? 't1' : 't9',
        attempt: isT1 ? i : i - LATEST_INDEX - 1,
        job_name: `job-${i}`,
        status: 'failed',
        failure_class: null,
        failure_reason: null,
        dispatched_at: null,
        queued_at: null,
        started_at: '2026-01-01T00:00:00Z',
        finished_at: '2026-01-01T00:01:00Z',
        execution_seconds: 60,
        error_message: i === LATEST_INDEX ? LATEST_ERROR_MESSAGE : `stale-error-${i}`,
        log_s3_key: i === LATEST_INDEX ? LATEST_LOG_S3_KEY : `logs/attempt-${i}.log`,
        run_results_uri: null,
        telemetry: null,
      });
    }
    return rows;
  }

  function pagedAttemptsHandler(url: string) {
    const parsed = new URL(url, 'http://localhost');
    const offset = Number(parsed.searchParams.get('offset') ?? '0');
    const limit = Number(parsed.searchParams.get('limit') ?? '200');
    const all = buildAttempts();
    return Promise.resolve({
      attempts: all.slice(offset, offset + limit),
      total_count: all.length,
    });
  }

  it('renders the error message and log link of an attempt beyond page 1 (index 400 of 412)', async () => {
    const fetchMock = mockFetchSequence({
      ...failedRoutes(),
      [`/api/runs/${RUN_ID}/attempts`]: pagedAttemptsHandler,
    });
    vi.stubGlobal('fetch', fetchMock);

    render(withRouter({ last_run_id: RUN_ID }));

    // t1's highest-numbered attempt lives on page 3 (offset=400); if
    // DetailPage regressed to a single fetch, only page 1's attempts would
    // ever be grouped for t1, and this text would never appear. (ErrorCell
    // renders the message twice — a truncated span plus a full-text div
    // revealed via CSS on "more" — hence findAllByText.)
    expect((await screen.findAllByText(LATEST_ERROR_MESSAGE)).length).toBeGreaterThan(0);

    const logLink = screen.getByRole('link', { name: /logs/i });
    expect(logLink.getAttribute('href')).toContain(encodeURIComponent(LATEST_LOG_S3_KEY));

    // Guard against a mock that ignores `offset` (which would pass even
    // against a broken single-fetch implementation): assert the component
    // actually requested pages 2 and 3.
    const calls = fetchMock.mock.calls.map(c => String(c[0]));
    const attemptCalls = calls.filter(u => u.includes(`/api/runs/${RUN_ID}/attempts`));
    expect(attemptCalls.some(u => u.includes('offset=200'))).toBe(true);
    expect(attemptCalls.some(u => u.includes('offset=400'))).toBe(true);
  });
});

describe('DetailPage — historical run attempts', () => {
  const OLD_RUN_ID = 'run-old';

  function historicalRoutes() {
    return {
      ...failedRoutes(),
      [`/api/schedules/${SCHED}/runs`]: async () => ({
        runs: [
          {
            run_id: OLD_RUN_ID, schedule_name: SCHED, status: 'failed',
            created_at: '2026-09-01T10:00:00.850Z', completed_at: '2026-09-01T10:05:00.007Z',
          },
        ],
      }),
      [`/api/runs/${OLD_RUN_ID}/graph`]: async () => ({
        nodes: [
          { node_id: 'svc1.public.old_orders', node_type: 'dbt-model', schedule_name: SCHED, status: 'failed' },
        ],
        edges: [],
        run_promotion_seq: 6,
        latest_promotion_seq: 7,
      }),
      [`/api/runs/${OLD_RUN_ID}/tasks`]: async () => ({
        total_count: 1,
        tasks: [
          {
            task_id: 'old-t1', project_name: 'svc1', schema_name: 'public', table_name: 'old_orders',
            job_name: '', status: 'failed', attempt: 1, max_retries: 1, created_at: null,
          },
        ],
      }),
      [`/api/runs/${OLD_RUN_ID}/attempts`]: async () => ({
        total_count: 2,
        attempts: [0, 1].map((n): TaskAttempt => ({
          task_id: 'old-t1', attempt: n, job_name: `old-t1-${n}`, status: 'failed',
          failure_class: 'user_code', failure_reason: n === 0 ? 'timeout' : 'compile_error',
          dispatched_at: null, queued_at: null, started_at: null, finished_at: null,
          execution_seconds: null, error_message: `old failure ${n}`,
          log_s3_key: `logs/old-t1-${n}.log`, run_results_uri: null, telemetry: EVERY_STAGE_KNOWN,
        })),
      }),
    };
  }

  it("names the runtime of a historical run's node after its type in that run's release", async () => {
    // The node was a Python node then, and is a dbt model in the latest run and in the live release.
    const ofType = (node_type: string, run_promotion_seq: number) => async () => ({
      nodes: [{ node_id: 'svc1.public.old_orders', node_type, schedule_name: SCHED, status: 'failed' }],
      edges: [], run_promotion_seq, latest_promotion_seq: 7,
    });
    vi.stubGlobal('fetch', mockFetchSequence({
      ...historicalRoutes(),
      [`/api/runs/${OLD_RUN_ID}/graph`]: ofType('python-node', 6),
      [`/api/runs/${RUN_ID}/graph`]: ofType('dbt-model', 7),
      [`/api/schedules/${SCHED}/graph`]: ofType('dbt-model', 7),
    }));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
      await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(1));
      fireEvent.click(container.querySelector('.run-row')!);
      fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));

      const row = (await screen.findByText('old_orders')).closest('tr')!;
      await waitFor(() => (
        expect(within(row).getByRole('img').getAttribute('aria-label')!.split('; ')[2]).toBe('Python 12.800s')
      ));
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('shows the attempts of a historical run', async () => {
    const fetchMock = mockFetchSequence(historicalRoutes());
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('orders')).toBeInTheDocument();

      fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
      await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(1));
      fireEvent.click(container.querySelector('.run-row')!);
      fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));

      // The past run's rows come from run-controller, not from its graph:
      // the task carries its own attempt, read as attempt+1 / max_retries+1.
      const nameCell = await screen.findByText('old_orders');
      const row = nameCell.closest('tr')!;
      expect(row.querySelector('.nodes-attempt')?.textContent).toBe('2 / 2');
      expect(screen.queryByText('orders')).toBeNull();
      // The header gives the past run's own length, and the time of its two attempts.
      expect(container.querySelector('.node-time__what')?.textContent)
        .toBe('Run length 4m 59.157s · node time 1m 36.600s');

      fireEvent.click(row);
      const block = container.querySelector('.run-attempts') as HTMLElement;
      expect(block).toBeTruthy();
      const rows = Array.from(block.querySelectorAll<HTMLElement>('.attempt-row'));
      expect(rows.map(r => cellsOf(r)[0])).toEqual(['1', '2']);
      expect(within(block).getByText('user_code · compile_error')).toBeInTheDocument();
      expect(within(rows[0]).getByRole('link', { name: 'open log ↗' }).getAttribute('href'))
        .toContain(encodeURIComponent('logs/old-t1-0.log'));

      const urls = fetchMock.mock.calls.map(c => String(c[0]));
      expect(urls.some(u => u.startsWith(`/api/runs/${OLD_RUN_ID}/tasks`))).toBe(true);
      expect(urls.some(u => u.startsWith(`/api/runs/${OLD_RUN_ID}/attempts`))).toBe(true);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('never shows the latest run\'s rows while a chosen past run is still loading', async () => {
    // The past run's tasks never arrive: the Run tab must read as loading,
    // not keep the latest run's rows under the past run strip.
    const fetchMock = mockFetchSequence({
      ...historicalRoutes(),
      [`/api/runs/${OLD_RUN_ID}/tasks`]: () => new Promise(() => {}),
    });
    vi.stubGlobal('fetch', fetchMock);
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('orders')).toBeInTheDocument();

      fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
      await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(1));
      fireEvent.click(container.querySelector('.run-row')!);
      fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));

      expect(await screen.findByText('Loading run…')).toBeInTheDocument();
      expect(screen.queryByText('orders')).toBeNull();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('DetailPage — Run List project grouping', () => {
  const NODE_A = 'svc1.public.orders';
  const NODE_B = 'svc2.public.payments';

  function multiProjectRoutes() {
    return {
      ...failedRoutes(),
      [`/api/runs/${RUN_ID}/graph`]: async () => ({
        nodes: [
          { node_id: NODE_A, node_type: 'dbt-model', schedule_name: SCHED, status: 'succeeded' },
          { node_id: NODE_B, node_type: 'dbt-model', schedule_name: SCHED, status: 'failed' },
        ],
        edges: [{ from_node_id: NODE_A, to_node_id: NODE_B }],
        run_promotion_seq: 7,
        latest_promotion_seq: 7,
      }),
      [`/api/runs/${RUN_ID}/tasks`]: async () => ({
        tasks: [
          {
            task_id: 't1', project_name: 'svc1', schema_name: 'public', table_name: 'orders',
            job_name: '', status: 'succeeded', attempt: 0, max_retries: 0, created_at: null,
          },
          {
            task_id: 't2', project_name: 'svc2', schema_name: 'public', table_name: 'payments',
            job_name: '', status: 'failed', attempt: 0, max_retries: 0, created_at: null,
          },
        ],
      }),
    };
  }

  // Node rows carry the table_name in `.nodes-node-name`; a project is
  // expanded when its rows are present, collapsed when only the group header
  // shows.
  function tableNodeNames(container: HTMLElement): (string | null)[] {
    return [...container.querySelectorAll('.nodes-node-name')].map(el => el.textContent);
  }

  it('defaults project groups to collapsed when several projects exist', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(multiProjectRoutes()));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));

      // One collapsible header per project; the node rows are hidden until a
      // group is opened.
      await waitFor(() => {
        expect(container.querySelectorAll('.nodes-group-row')).toHaveLength(2);
      });
      expect(screen.queryByText('orders')).toBeNull();
      expect(screen.queryByText('payments')).toBeNull();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('expanding a group reveals its node rows while the other stays collapsed', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(multiProjectRoutes()));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      await waitFor(() => {
        expect(container.querySelectorAll('.nodes-group-row').length).toBe(2);
      });

      const svc1Header = [...container.querySelectorAll('.nodes-group-row')]
        .find(h => h.textContent?.includes('svc1'))!;
      fireEvent.click(svc1Header);

      await waitFor(() => {
        expect(tableNodeNames(container)).toContain('orders');
      });
      // The other project stays collapsed.
      expect(tableNodeNames(container)).not.toContain('payments');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('collapsing an expanded group hides its node rows again', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(multiProjectRoutes()));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      await waitFor(() => {
        expect(container.querySelectorAll('.nodes-group-row').length).toBe(2);
      });

      const svc1Header = [...container.querySelectorAll('.nodes-group-row')]
        .find(h => h.textContent?.includes('svc1'))!;
      fireEvent.click(svc1Header);
      await waitFor(() => {
        expect(tableNodeNames(container)).toContain('orders');
      });

      fireEvent.click(svc1Header); // collapse again
      await waitFor(() => {
        expect(tableNodeNames(container)).not.toContain('orders');
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('DetailPage — a run of one project', () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it('shows the nodes of the project, whose header has no button because it cannot close', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(freshRoutes()));
    render(withRouter({ last_run_id: RUN_ID }));
    const node = await screen.findByText('orders');
    const header = screen.getByText('svc1').closest('tr')!;
    await waitFor(() => expect(within(header).queryByRole('button')).toBeNull());
    fireEvent.click(header);
    expect(node).toBeInTheDocument();
  });
});

describe('DetailPage — the runtime of a node', () => {
  it("has the name of the node's type in the run's release, and no name before that is known", async () => {
    // The node was a dbt model when the run ran, and is a Python node in the live release.
    const ofType = (node_type: string) => ({
      nodes: [{ node_id: SAMPLE_NODE_ID, node_type, schedule_name: SCHED, status: 'failed' }],
      edges: [], run_promotion_seq: 7, latest_promotion_seq: 8,
    });
    let answerRunGraph = (_graph: unknown) => {};
    globalThis.fetch = mockFetchSequence({
      ...freshRoutes(),
      [`/api/runs/${RUN_ID}/graph`]: () => new Promise((resolve) => { answerRunGraph = resolve; }),
      [`/api/schedules/${SCHED}/graph`]: async () => ofType('python-node'),
      [`/api/runs/${RUN_ID}/attempts`]: async () => ({
        attempts: [anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN })], total_count: 1,
      }),
    }) as unknown as typeof fetch;
    render(withRouter({ last_run_id: RUN_ID }));
    const row = (await screen.findByText('orders')).closest('tr')!;
    const runtime = async () => (await within(row).findByRole('img')).getAttribute('aria-label')!.split('; ')[2];
    expect(await runtime()).toBe('runtime 6.400s');
    await act(async () => { answerRunGraph(ofType('dbt-model')); });
    expect(await runtime()).toBe('dbt 6.400s');
  });
});

describe('DetailPage — panel tabs keep loaded page state', () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it('keeps the loaded Past Runs list after the Past Runs tab is selected', async () => {
    vi.stubGlobal('fetch', mockFetchSequence({
      ...freshRoutes(),
      [`/api/schedules/${SCHED}/runs`]: async () => ({
        runs: [
          { run_id: 'run-a', schedule_name: SCHED, status: 'succeeded', created_at: '2026-09-01T10:00:00Z', completed_at: '2026-09-01T10:01:00Z' },
          { run_id: 'run-b', schedule_name: SCHED, status: 'failed', created_at: '2026-09-02T10:00:00Z', completed_at: '2026-09-02T10:01:00Z' },
        ],
      }),
    }));

    // Arriving from the dashboard card: the last run id travels as navigation state.
    render(withRouter({ last_run_id: RUN_ID }));

    const pastRunsTab = await screen.findByRole('tab', { name: /past runs/i });
    await waitFor(() => expect(within(pastRunsTab).getByText('2')).toBeInTheDocument());

    // Selecting a panel tab only rewrites the query string. That navigation
    // carries no state and must not reset the page.
    fireEvent.click(pastRunsTab);

    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /past runs/i })).toHaveClass('tabs__tab--active');
    });
    expect(within(screen.getByRole('tab', { name: /past runs/i })).getByText('2')).toBeInTheDocument();
    expect(screen.getAllByText(/^(succeeded|failed)$/, { selector: '.pill-sm' })).toHaveLength(2);
    expect(screen.queryByText('No runs yet.')).toBeNull();
  });
});

describe('DetailPage — Run / Past runs tabs', () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it('defaults to the Run tab with the List view, then switches to the swimlane Graph', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(failedRoutes()));
    const { container } = render(withRouter({ last_run_id: RUN_ID }));

    // Run tab is the default active tab, and its List sub-view is the default:
    // the node table row for the run's single node is visible.
    expect(await screen.findByText('orders')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /^run$/i })).toHaveClass('tabs__tab--active');
    // List is the default view — the swimlane is not mounted yet.
    expect(container.querySelector('.swim-node')).toBeNull();

    // Switching the Run view to Graph mounts the swimlane.
    fireEvent.click(screen.getByRole('button', { name: /^graph$/i }));
    await waitFor(() => expect(container.querySelector('.swim-node')).toBeTruthy());
  });

  it('shows the run-progress header on the Run tab', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(failedRoutes()));
    render(withRouter({ last_run_id: RUN_ID }));

    // The progress header aggregates the live task set; the single failed task
    // means 100% complete (done = succeeded + failed + skipped).
    expect(await screen.findByTestId('run-progress-pct')).toHaveTextContent('100%');
    expect(screen.getByTestId('count-failed')).toHaveTextContent('1');
  });

  it('does not render the latest view graph card or its Selected node card', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(failedRoutes()));
    const { container } = render(withRouter({ last_run_id: RUN_ID }));

    await screen.findByText('orders');
    expect(container.querySelector('.detail-graph-card')).toBeNull();
    expect(container.querySelector('.selected-node-card')).toBeNull();
    // The Run tab defaults to the List view, so no graph is rendered there.
    expect(container.querySelector('.rows-stage')).toBeNull();
    expect(container.querySelector('.swim-node')).toBeNull();
  });
});

describe('DetailPage — Run tab empty/loading states', () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  // A schedule that has never run resolves lastRunId to null, fetches no tasks,
  // and has no runs. The Run tab must show "No runs yet." rather than rendering
  // RunProgressHeader over an empty task list (which reads as a fake 0%).
  function noRunsRoutes() {
    return {
      [`/api/schedules/${SCHED}/graph`]: async () => ({ nodes: [], edges: [] }),
      [`/api/schedules/${SCHED}/runs`]: async () => ({ runs: [] }),
      '/api/schedules': async () => ({
        schedules: [{ schedule_name: SCHED, last_run_id: null }],
      }),
    };
  }

  it('shows "No runs yet." (not a 0% progress bar) for a schedule with no runs/tasks', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(noRunsRoutes()));

    // No navigation state: lastRunId is resolved from /api/schedules and lands
    // on null for a schedule that has never run.
    render(withRouter(null));

    expect(await screen.findByText('No runs yet.')).toBeInTheDocument();
    // The fake progress bar must NOT be rendered for a never-run schedule.
    expect(screen.queryByTestId('run-progress-pct')).toBeNull();
  });
});

describe('DetailPage — brand header', () => {
  it('starts the header with the brand, before the back link', async () => {
    const fetchMock = mockFetchSequence(failedRoutes());
    vi.stubGlobal('fetch', fetchMock);
    const { container } = render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByRole('button', { name: /^▶ Start run$/ });

    const header = container.querySelector('.page-header')!;
    const brand = header.querySelector('a.brand');
    expect(brand).toHaveAttribute('href', '/');
    const back = header.querySelector('.detail-back-link')!;
    expect(brand!.compareDocumentPosition(back) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });
});

// A promise a test settles by hand, to hold one read in flight while the page
// moves on.
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

// Lets every settled read land and every state update it causes render.
const flushReads = () => act(async () => { await new Promise((r) => setTimeout(r, 0)); });

function GoTo({ to }: { to: string }) {
  const navigate = useNavigate();
  return <button onClick={() => navigate(to)}>go</button>;
}

describe('DetailPage — arrival and teardown', () => {
  const OLD_RUN_ID = 'run-old';
  const runSummary = (id: string, schedule = SCHED) => ({
    run_id: id, schedule_name: schedule, status: 'failed',
    created_at: '2026-09-01T10:00:00Z', completed_at: '2026-09-01T10:05:00Z',
  });
  const taskRows = (table: string, status = 'failed') => ({
    total_count: 1,
    tasks: [{
      task_id: `t-${table}`, project_name: 'svc1', schema_name: 'public', table_name: table,
      job_name: table, status, attempt: 0, max_retries: 0, created_at: null,
    }],
  });
  const openPastRunsTab = async () => fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
  // Chooses the run in the n-th row of the Past runs list (row 0 is the live
  // run while one is active), then returns to the Run tab.
  const chooseRun = (container: HTMLElement, rowIndex: number) => {
    fireEvent.click(container.querySelectorAll('.run-row')[rowIndex]);
  };

  afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers(); });

  it('ignores a response for the schedule the page has left', async () => {
    const aRuns = deferred<unknown>();
    const fetchMock = mockFetchSequence({
      '/api/schedules/a/graph': async () => ({ nodes: [], edges: [] }),
      '/api/schedules/a/runs': () => aRuns.promise,
      '/api/schedules/b/graph': async () => ({ nodes: [], edges: [] }),
      '/api/schedules/b/runs': async () => ({ runs: [], total_count: 0 }),
      '/api/schedules': async () => ({ schedules: [] }),
    });
    vi.stubGlobal('fetch', fetchMock);
    const { container } = render(
      <MemoryRouter initialEntries={['/schedule/a']}>
        <GoTo to="/schedule/b" />
        <Routes>
          <Route path="/schedule/:name" element={<DetailPage />} />
        </Routes>
      </MemoryRouter>,
    );
    // The page cannot tell that schedule a never ran before its past runs are read.
    await screen.findByText('Loading run…');

    fireEvent.click(screen.getByRole('button', { name: 'go' }));
    await waitFor(() => expect(
      fetchMock.mock.calls.some((c) => String(c[0]).startsWith('/api/schedules/b/runs')),
    ).toBe(true));

    aRuns.resolve({ runs: [runSummary('a-run', 'a')], total_count: 4 });
    await flushReads();

    const pastRunsTab = await screen.findByRole('tab', { name: /past runs/i });
    expect(within(pastRunsTab).queryByText('4')).toBeNull();
    fireEvent.click(pastRunsTab);
    expect(container.querySelectorAll('.run-row')).toHaveLength(0);
  });

  it('stops polling the graph when a latest page unmounts', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const fetchMock = mockFetchSequence(latestRoutes());
    vi.stubGlobal('fetch', fetchMock);
    const graphReads = () => fetchMock.mock.calls
      .filter((c) => String(c[0]).startsWith(`/api/schedules/${LATEST_SCHED}/graph`)).length;

    const { unmount } = render(withLatestRouter());
    await screen.findByText('catalog');
    const first = graphReads();

    await vi.advanceTimersByTimeAsync(5000);
    expect(graphReads()).toBe(first + 1);

    unmount();
    await vi.advanceTimersByTimeAsync(15000);
    expect(graphReads()).toBe(first + 1);
  });

  it('does not show the first run\'s rows after another run is chosen', async () => {
    const firstTasks = deferred<unknown>();
    vi.stubGlobal('fetch', mockFetchSequence({
      ...freshRoutes(),
      [`/api/schedules/${SCHED}/runs`]: async () => ({
        runs: [runSummary('run-a'), runSummary('run-b')],
      }),
      '/api/runs/run-a/graph': async () => ({ nodes: [], edges: [], run_promotion_seq: 6, latest_promotion_seq: 7 }),
      '/api/runs/run-a/tasks': () => firstTasks.promise,
      '/api/runs/run-a/attempts': async () => ({ attempts: [], total_count: 0 }),
      '/api/runs/run-b/graph': async () => ({ nodes: [], edges: [], run_promotion_seq: 6, latest_promotion_seq: 7 }),
      '/api/runs/run-b/tasks': async () => taskRows('b_orders'),
      '/api/runs/run-b/attempts': async () => ({ attempts: [], total_count: 0 }),
    }));
    const { container } = render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('orders');

    await openPastRunsTab();
    await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(2));
    chooseRun(container, 0);
    chooseRun(container, 1);
    fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));
    await screen.findByText('b_orders');

    firstTasks.resolve(taskRows('a_orders'));
    await flushReads();

    expect(screen.getByText('b_orders')).toBeInTheDocument();
    expect(screen.queryByText('a_orders')).toBeNull();
  });

  describe('when a read fails', () => {
    const reject = async () => { throw new Error('read failed'); };

    it('keeps the rows when the past runs list fails', async () => {
      vi.stubGlobal('fetch', mockFetchSequence({ ...freshRoutes(), [`/api/schedules/${SCHED}/runs`]: reject }));
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('orders')).toBeInTheDocument();
      await openPastRunsTab();
      expect(container.querySelectorAll('.run-row')).toHaveLength(0);
    });

    it('says the run is unavailable when the tasks read fails', async () => {
      vi.stubGlobal('fetch', mockFetchSequence({ ...freshRoutes(), [`/api/runs/${RUN_ID}/tasks`]: reject }));
      render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('Run unavailable')).toBeInTheDocument();
      expect(screen.queryByText('Loading run…')).toBeNull();
    });

    it('keeps the tasks when the attempts read fails', async () => {
      vi.stubGlobal('fetch', mockFetchSequence({ ...freshRoutes(), [`/api/runs/${RUN_ID}/attempts`]: reject }));
      render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('orders')).toBeInTheDocument();
    });

    it('keeps the tasks when the run read fails', async () => {
      vi.stubGlobal('fetch', mockFetchSequence({ ...freshRoutes(), [`/api/runs/${RUN_ID}`]: reject }));
      render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByText('orders')).toBeInTheDocument();
    });

    it('shows "Graph unavailable" in latest mode when the graph read fails', async () => {
      vi.stubGlobal('fetch', mockFetchSequence({
        ...latestRoutes(),
        [`/api/schedules/${LATEST_SCHED}/graph`]: reject,
      }));
      render(withLatestRouter());
      expect(await screen.findByText('Graph unavailable')).toBeInTheDocument();
    });

    it('does not say "No runs yet." when the schedule list cannot be read on arrival', async () => {
      vi.stubGlobal('fetch', mockFetchSequence({
        [`/api/schedules/${SCHED}/graph`]: async () => ({ nodes: [], edges: [] }),
        [`/api/schedules/${SCHED}/runs`]: async () => ({ runs: [] }),
        '/api/schedules': reject,
      }));
      render(withRouter(null));
      expect(await screen.findByText('Run unavailable')).toBeInTheDocument();
      expect(screen.queryByText('No runs yet.')).toBeNull();
    });
  });

  it('keeps the new run\'s rows when the old run\'s final read lands late', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const finalRead = deferred<unknown>();
    let ended = false;
    let latestTaskReads = 0;
    const runAt = (status: string) => ({
      run_id: RUN_ID, schedule_name: SCHED, status,
      created_at: null, started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
    });
    vi.stubGlobal('fetch', mockFetchSequence({
      ...freshRoutes(),
      [`/api/runs/${RUN_ID}/tasks`]: async () => {
        latestTaskReads += 1;
        // Read 1 is the arrival read and read 2 the poll's; read 3 is the
        // final read after the poll saw the run end.
        return latestTaskReads === 3 ? finalRead.promise : taskRows('orders', 'running');
      },
      [`/api/runs/${RUN_ID}`]: async () => runAt(ended ? 'succeeded' : 'running'),
      [`/api/schedules/${SCHED}/runs`]: async () => ({ runs: [runSummary(OLD_RUN_ID)] }),
      [`/api/runs/${OLD_RUN_ID}/graph`]: async () => ({ nodes: [], edges: [], run_promotion_seq: 6, latest_promotion_seq: 7 }),
      [`/api/runs/${OLD_RUN_ID}/tasks`]: async () => taskRows('old_orders'),
      [`/api/runs/${OLD_RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
    }));
    const { container } = render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('orders');

    ended = true;
    await vi.advanceTimersByTimeAsync(5000);
    expect(latestTaskReads).toBe(3);

    await openPastRunsTab();
    await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(1));
    chooseRun(container, 0);
    fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));
    await screen.findByText('old_orders');

    finalRead.resolve(taskRows('orders', 'succeeded'));
    await flushReads();

    expect(screen.getByText('old_orders')).toBeInTheDocument();
    expect(screen.queryByText('orders')).toBeNull();
  });

  it('keeps the current schedule\'s request id when another schedule\'s late start answer lands', async () => {
    const aAnswer = deferred<Response>();
    const ids: Record<string, string[]> = { a: [], b: [] };
    const pages = mockFetchSequence({
      '/api/schedules/a/graph': async () => ({ nodes: [], edges: [] }),
      '/api/schedules/a/runs': async () => ({ runs: [], total_count: 0 }),
      '/api/schedules/b/graph': async () => ({ nodes: [], edges: [] }),
      '/api/schedules/b/runs': async () => ({ runs: [], total_count: 0 }),
      '/api/schedules': async () => ({ schedules: [] }),
    });
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const start = /^\/api\/schedules\/(a|b)\/manual-run$/.exec(String(input));
      if (!start) return pages(input);
      ids[start[1]].push(JSON.parse(String(init?.body)).request_id);
      // Schedule a's answer is held; schedule b's first answer is a gateway error.
      return start[1] === 'a'
        ? aAnswer.promise
        : ({ ok: false, status: 503, json: async () => ({}) } as Response);
    }));
    render(
      <MemoryRouter initialEntries={['/schedule/a']}>
        <GoTo to="/schedule/b" />
        <Routes>
          <Route path="/schedule/:name" element={<DetailPage />} />
        </Routes>
      </MemoryRouter>,
    );
    const press = async () => fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    await press();
    await waitFor(() => expect(ids.a).toHaveLength(1));
    fireEvent.click(screen.getByRole('button', { name: 'go' }));
    await press();
    await waitFor(() => expect(ids.b).toHaveLength(1));
    await screen.findByText('Request failed — please try again');

    aAnswer.resolve({ ok: true, status: 200, json: async () => ({}) } as Response);
    await flushReads();
    await press();

    // A 503 may be a timed-out call whose run committed: the retry repeats the id.
    await waitFor(() => expect(ids.b).toHaveLength(2));
    expect(ids.b[1]).toBe(ids.b[0]);
  });
});

describe('DetailPage — following the newest run', () => {
  const NEW_RUN_ID = 'run-new';
  const PAST_RUN_ID = 'run-past';
  const taskRows = (table: string, status = 'succeeded') => ({
    total_count: 1,
    tasks: [{
      task_id: `t-${table}`, project_name: 'svc1', schema_name: 'public', table_name: table,
      job_name: table, status, attempt: 0, max_retries: 0, created_at: null,
    }],
  });
  const runOf = (id: string, status: string) => ({
    run_id: id, schedule_name: SCHED, status,
    created_at: '2026-09-01T10:00:00Z', started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
  });
  const graphOf = (table: string) => ({
    nodes: [{ node_id: `svc1.public.${table}`, node_type: 'dbt-model', schedule_name: SCHED }],
    edges: [], run_promotion_seq: 7, latest_promotion_seq: 7,
  });

  // A schedule whose shown run, RUN_ID, has ended. `state.lastRunId` is what
  // the schedule list names, `state.newRunStatus` the status of NEW_RUN_ID, and
  // `state.pastRuns` what the Past runs list answers.
  function schedule() {
    const state = {
      lastRunId: RUN_ID,
      newRunStatus: 'running',
      pastRuns: [runOf(RUN_ID, 'succeeded')] as unknown[],
      listFails: false,
      runsReads: 0,
    };
    const fetchMock = mockFetchSequence({
      [`/api/runs/${NEW_RUN_ID}/graph`]: async () => graphOf('new_orders'),
      [`/api/runs/${NEW_RUN_ID}/tasks`]: async () => taskRows('new_orders', state.newRunStatus),
      [`/api/runs/${NEW_RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
      [`/api/runs/${NEW_RUN_ID}`]: async () => runOf(NEW_RUN_ID, state.newRunStatus),
      [`/api/runs/${PAST_RUN_ID}/graph`]: async () => graphOf('past_orders'),
      [`/api/runs/${PAST_RUN_ID}/tasks`]: async () => taskRows('past_orders'),
      [`/api/runs/${PAST_RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
      [`/api/runs/${RUN_ID}/graph`]: async () => graphOf('old_orders'),
      [`/api/runs/${RUN_ID}/tasks`]: async () => taskRows('old_orders'),
      [`/api/runs/${RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
      [`/api/runs/${RUN_ID}`]: async () => runOf(RUN_ID, 'succeeded'),
      [`/api/schedules/${SCHED}/graph`]: async () => graphOf('scheduled_orders'),
      [`/api/schedules/${SCHED}/manual-run`]: async () => {
        state.lastRunId = NEW_RUN_ID;
        return { run_id: NEW_RUN_ID };
      },
      [`/api/schedules/${SCHED}/runs`]: async () => {
        state.runsReads += 1;
        return { runs: state.pastRuns, total_count: state.pastRuns.length };
      },
      '/api/schedules': async () => {
        if (state.listFails) throw new Error('no answer');
        return { schedules: [{ schedule_name: SCHED, last_run_id: state.lastRunId }] };
      },
    });
    vi.stubGlobal('fetch', fetchMock);
    return state;
  }
  const useFakeInterval = () => vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  const nextPoll = () => act(async () => { await vi.advanceTimersByTimeAsync(5000); });

  afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers(); });

  it('shows the run its Start run started, without a reload', async () => {
    schedule();
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    fireEvent.click(await screen.findByRole('button', { name: /^▶ Start run$/ }));

    await screen.findByText('new_orders');
    expect(screen.queryByText('old_orders')).toBeNull();
  });

  it('shows a run started elsewhere at its next poll', async () => {
    useFakeInterval();
    const state = schedule();
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    state.lastRunId = NEW_RUN_ID;
    await nextPoll();

    await screen.findByText('new_orders');
    expect(screen.queryByText('old_orders')).toBeNull();
  });

  it('drops the old run\'s rows as soon as it moves to a new run', async () => {
    useFakeInterval();
    const state = schedule();
    const newTasks = deferred<unknown>();
    const answer = globalThis.fetch;
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => (
      String(input).includes(`/api/runs/${NEW_RUN_ID}/tasks`)
        ? { ok: true, status: 200, json: async () => newTasks.promise } as Response
        : answer(input)
    )));
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    state.lastRunId = NEW_RUN_ID;
    await nextPoll();
    await waitFor(() => expect(screen.queryByText('old_orders')).toBeNull());

    newTasks.resolve(taskRows('new_orders', 'running'));
    await screen.findByText('new_orders');
  });

  it('polls a run it followed until the run ends', async () => {
    useFakeInterval();
    const state = schedule();
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    state.lastRunId = NEW_RUN_ID;
    await nextPoll();
    await waitFor(() => expect(screen.getByRole('button', { name: /Start run/ })).toBeDisabled());

    state.newRunStatus = 'succeeded';
    await nextPoll();
    await nextPoll();
    await waitFor(() => expect(screen.getByRole('button', { name: /Start run/ })).not.toBeDisabled());
  });

  it('adds the run to Past runs once it has ended', async () => {
    useFakeInterval();
    const state = schedule();
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');
    await screen.findByRole('tab', { name: /past runs\s*1/i });

    state.lastRunId = NEW_RUN_ID;
    await nextPoll();
    await screen.findByText('new_orders');

    state.newRunStatus = 'succeeded';
    state.pastRuns = [runOf(NEW_RUN_ID, 'succeeded'), runOf(RUN_ID, 'succeeded')];
    await nextPoll();

    await screen.findByRole('tab', { name: /past runs\s*2/i });
  });

  it('keeps a chosen past run on screen while a new run starts', async () => {
    useFakeInterval();
    const state = schedule();
    state.pastRuns = [runOf(PAST_RUN_ID, 'succeeded')];
    const { container } = render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');
    fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
    await waitFor(() => expect(container.querySelectorAll('.run-row').length).toBeGreaterThan(0));
    fireEvent.click(container.querySelectorAll('.run-row')[0]);
    fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));
    await screen.findByText('past_orders');

    state.lastRunId = NEW_RUN_ID;
    await nextPoll();
    await flushReads();

    expect(screen.getByText('past_orders')).toBeInTheDocument();
    expect(screen.queryByText('new_orders')).toBeNull();
  });

  it('holds the shown run and says so while the schedule list cannot be read, then recovers', async () => {
    useFakeInterval();
    const state = schedule();
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    state.listFails = true;
    await nextPoll();

    await screen.findByText(/Can.t read the latest data/);
    expect(screen.getByText('old_orders')).toBeInTheDocument();

    state.listFails = false;
    await nextPoll();
    await waitFor(() => expect(screen.queryByText(/Can.t read the latest data/)).toBeNull());
  });

  it('stays on the new run when an older read of the schedule list answers late', async () => {
    useFakeInterval();
    const state = schedule();
    const answer = globalThis.fetch;
    const slowList = deferred<unknown>();
    let listReads = 0;
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      if (String(input).endsWith('/api/schedules')) {
        listReads += 1;
        if (listReads === 1) return { ok: true, status: 200, json: async () => slowList.promise } as Response;
      }
      return answer(input);
    }));
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    await nextPoll();
    state.lastRunId = NEW_RUN_ID;
    await nextPoll();
    await screen.findByText('new_orders');

    slowList.resolve({ schedules: [{ schedule_name: SCHED, last_run_id: RUN_ID }] });
    await flushReads();

    expect(screen.getByText('new_orders')).toBeInTheDocument();
    expect(screen.queryByText('old_orders')).toBeNull();
  });

  it('keeps the shown run when the schedule list names no run', async () => {
    useFakeInterval();
    const state = schedule();
    render(withRouter({ last_run_id: RUN_ID }));
    await screen.findByText('old_orders');

    state.lastRunId = null as unknown as string;
    await nextPoll();
    await flushReads();

    expect(screen.getByText('old_orders')).toBeInTheDocument();
  });
});

describe('DetailPage — the release link of the shown run', () => {
  const OLD_RUN_ID = 'run-old';
  const taskRow = (name: string) => ({
    task_id: `t-${name}`, project_name: 'svc1', schema_name: 'public', table_name: name,
    job_name: '', status: 'failed', attempt: 0, max_retries: 0, created_at: null,
  });
  const latestRun = {
    run_id: RUN_ID, schedule_name: SCHED, status: 'failed', release_id: 'rel-latest',
    created_at: null, started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
  };

  // The page shows the latest run (rel-latest) and lists one past run, whose
  // summary carries pastRelease.
  function routesWithPastRun(pastRelease: string | null, oldTasks?: () => Promise<unknown>) {
    return {
      ...freshRoutes(),
      [`/api/runs/${RUN_ID}`]: async () => latestRun,
      [`/api/schedules/${SCHED}/runs`]: async () => ({
        runs: [
          { run_id: OLD_RUN_ID, schedule_name: SCHED, status: 'failed', release_id: pastRelease,
            created_at: '2026-09-01T10:00:00Z', completed_at: '2026-09-01T10:05:00Z' },
        ],
      }),
      [`/api/runs/${OLD_RUN_ID}/graph`]: async () => ({ nodes: [], edges: [], run_promotion_seq: 6, latest_promotion_seq: 7 }),
      [`/api/runs/${OLD_RUN_ID}/tasks`]: oldTasks ?? (async () => ({ total_count: 1, tasks: [taskRow('old_orders')] })),
      [`/api/runs/${OLD_RUN_ID}/attempts`]: async () => ({ attempts: [], total_count: 0 }),
    };
  }

  async function selectPastRun(container: HTMLElement) {
    fireEvent.click(await screen.findByRole('tab', { name: /past runs/i }));
    // The latest run is terminal, so the list holds only the past run.
    await waitFor(() => expect(container.querySelectorAll('.run-row')).toHaveLength(1));
    fireEvent.click(container.querySelector('.run-row')!);
    fireEvent.click(screen.getByRole('tab', { name: /^run$/i }));
  }

  const releaseLinks = () => screen.queryAllByRole('link').map((a) => a.getAttribute('href')).filter((h) => h?.startsWith('/releases/'));

  it('links the latest run to its release when no past run is selected', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(routesWithPastRun('rel-old')));
    try {
      render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByRole('link', { name: 'rel-latest' })).toHaveAttribute('href', '/releases/rel-latest');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('links a selected past run to its own release, never the latest run\'s', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(routesWithPastRun('rel-old')));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByRole('link', { name: 'rel-latest' })).toBeInTheDocument();
      await selectPastRun(container);
      expect(await screen.findByText('old_orders')).toBeInTheDocument();
      expect(screen.getByRole('link', { name: 'rel-old' })).toHaveAttribute('href', '/releases/rel-old');
      expect(screen.queryByRole('link', { name: 'rel-latest' })).toBeNull();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('shows no release link for a past run without a release', async () => {
    vi.stubGlobal('fetch', mockFetchSequence(routesWithPastRun(null)));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByRole('link', { name: 'rel-latest' })).toBeInTheDocument();
      await selectPastRun(container);
      expect(await screen.findByText('old_orders')).toBeInTheDocument();
      expect(releaseLinks()).toEqual([]);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('shows no release link from the latest run while a past run is loading', async () => {
    let releaseTasks: (() => void) | undefined;
    const held = new Promise<void>((resolve) => { releaseTasks = resolve; });
    vi.stubGlobal('fetch', mockFetchSequence(routesWithPastRun('rel-old', async () => {
      await held;
      return { total_count: 1, tasks: [taskRow('old_orders')] };
    })));
    try {
      const { container } = render(withRouter({ last_run_id: RUN_ID }));
      expect(await screen.findByRole('link', { name: 'rel-latest' })).toBeInTheDocument();
      await selectPastRun(container);
      await screen.findByText('Loading run…');
      expect(releaseLinks()).toEqual([]);
      releaseTasks?.();
      expect(await screen.findByRole('link', { name: 'rel-old' })).toBeInTheDocument();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
