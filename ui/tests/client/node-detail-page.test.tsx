// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { useEffect } from 'react';
import { render, cleanup, screen, fireEvent, waitFor, act, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Routes, Route, useLocation, useNavigate, useParams } from 'react-router';
import NodeDetailPage from '../../src/client/NodeDetailPage';
import type { AttemptTelemetry, NodeDetailFrom, TaskAttempt } from '../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, current, ended, EVERY_STAGE_KNOWN, IN_CONTINUO_END, IN_KUBERNETES_START,
  IN_RUNTIME, LIVE_NO_BREAKDOWN, LIVE_NUMBERS, MEDIANS, NO_BREAKDOWN, telemetryOf,
} from './fixtures/attempt-telemetry';
import { FakeSocket } from './fixtures/fake-socket';
import { aQuery, DBT_QUERIES } from './fixtures/query-list';
import { cellsOf, marksOf, openStateOf } from './fixtures/table';

const mockFetch = vi.fn();
beforeEach(() => {
  mockFetch.mockReset();
  vi.stubGlobal('fetch', mockFetch);
});

function jsonResp(body: unknown, status = 200) {
  return Promise.resolve({ ok: status >= 200 && status < 300, status, json: async () => body } as Response);
}

// Opens the page from a place of the app (from), at an address that names an
// operation or none, as a new tab does.
function renderPage(from?: NodeDetailFrom, operation?: string) {
  const search = operation ? `?operation=${operation}` : '';
  return render(
    <MemoryRouter initialEntries={[{ pathname: '/node/svc.schema.tbl', search, state: from ? { from } : null }]}>
      <Routes>
        <Route path="/" element={<div>NODES TAB</div>} />
        <Route path="/schedule/:name" element={<div>RUN MODE</div>} />
        <Route path="/schedule/:name/latest" element={<div>LATEST MODE</div>} />
        <Route path="/run/:id" element={<OpenedRun />} />
        <Route path="/node/:fqn" element={<><NodeDetailPage /><Browser /></>} />
      </Routes>
    </MemoryRouter>,
  );
}

function OpenedRun() {
  return <div>RUN {useParams().id}</div>;
}

// A response the test answers by hand, when it chooses.
function deferred() {
  let resolve!: (r: Response) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<Response>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

// The browser around the page: it records the address the router is at, for a
// test that reads what the page wrote there, and has a Back button.
let address = '';
function Browser() {
  const { pathname, search } = useLocation();
  const navigate = useNavigate();
  useEffect(() => { address = pathname + search; }, [pathname, search]);
  return <button type="button" onClick={() => navigate(-1)}>browser back</button>;
}

const flush = () => act(async () => { await new Promise(r => setTimeout(r, 0)); });

// The page with a button for each node it can move to, in the same route,
// so the page stays mounted while its node changes.
function GoTo({ fqn }: { fqn: string }) {
  const navigate = useNavigate();
  return <button type="button" onClick={() => navigate(`/node/${fqn}`)}>go to {fqn}</button>;
}
function renderWithLinksTo(...fqns: string[]) {
  return render(
    <MemoryRouter initialEntries={['/node/svc.schema.tbl']}>
      <Routes>
        <Route
          path="/node/:fqn"
          element={<>{fqns.map(fqn => <GoTo key={fqn} fqn={fqn} />)}<NodeDetailPage /></>}
        />
      </Routes>
    </MemoryRouter>,
  );
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// bodyOf parses the JSON body of a recorded POST.
function bodyOf(init: RequestInit | undefined): Record<string, unknown> {
  return JSON.parse(String(init?.body));
}

// confirmFullRefresh clicks the dialog's Full refresh button once the dialog
// has stopped reading the plan, which keeps the button disabled.
async function confirmFullRefresh() {
  const button = screen.getByRole('button', { name: /^full refresh$/i });
  await waitFor(() => expect(button).toBeEnabled());
  await userEvent.click(button);
}

const mkRun = (over: Partial<{ run_id: string; task_id: string; kind: string; task_status: string; attempt: number; created_at: string; started_at: string | null; completed_at: string | null; error_message: string | null; failure_class: string | null; failure_reason: string | null; node_type: string; image_tag: string; attempts: TaskAttempt[] }>) => ({
  run_id: 'r1', schedule_name: 'daily', kind: 'cron', node_type: 'dbt-model',
  run_status: 'succeeded', task_id: 't1',
  task_status: 'succeeded', attempt: 0, failure_class: null, failure_reason: null,
  image_tag: 'v1',
  created_at: '2026-05-10T10:00:00Z',
  started_at: '2026-05-10T10:00:05Z',
  completed_at: '2026-05-10T10:01:00Z',
  error_message: null, log_s3_key: null,
  ...over,
});

describe('NodeDetailPage', () => {
  it('renders the node FQN in the header', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    renderPage();
    expect(await screen.findByText(/svc\.schema\.tbl/)).toBeInTheDocument();
  });

  it('shows the image tag column and no manifest column in the run history', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [mkRun({})] }));
    renderPage();
    expect(await screen.findByRole('columnheader', { name: 'Image tag' })).toBeInTheDocument();
    expect(screen.queryByRole('columnheader', { name: /manifest/i })).not.toBeInTheDocument();
  });

  it.each([
    ['ghcr.io/acme/py-daily-kpis:1.14.2', '1.14.2'],
    ['localhost:5000/py-daily-kpis:1.14.2', '1.14.2'],
    ['python:3.14@sha256:0f1e2d', '3.14'],
  ])('shows the tag of the image %s alone, with the whole reference as its title', async (image_tag, tag) => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [mkRun({ image_tag })] }));
    renderPage();
    const shown = await screen.findByTitle(image_tag);
    expect(shown).toHaveTextContent(tag);
    expect(shown.closest('td')!.textContent).toBe(tag);
  });

  it.each([
    'v1', '44c803d', 'py-daily-kpis', 'ghcr.io/acme/py-daily-kpis', 'localhost:5000/py-daily-kpis', 'ghcr.io/acme/py-daily-kpis@sha256:0f1e2d',
  ])('shows the image %s as it is, as it is a tag or has none', async (image_tag) => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [mkRun({ image_tag })] }));
    renderPage();
    const shown = await screen.findByText(image_tag);
    expect(shown.closest('td')!.textContent).toBe(image_tag);
    expect(shown).not.toHaveAttribute('title');
  });

  it('renders Run-this-node and Run-on-an-older-release buttons', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    renderPage();
    expect(await screen.findByRole('button', { name: /run this node/i })).toBeInTheDocument();
    expect(await screen.findByRole('button', { name: /run on an older release/i })).toBeInTheDocument();
  });

  it('latest button POSTs /api/nodes/svc/schema/tbl/run with empty body', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/nodes/svc/schema/tbl/run' && init?.method === 'POST') {
        return jsonResp({ run_id: 'new-r', schedule_name: 'single-node-run-abc12345' });
      }
      return jsonResp({ tasks: [] });
    });
    renderPage();
    fireEvent.click(await screen.findByRole('button', { name: /run this node/i }));
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      const postCall = calls.find(c => String(c[0]).includes('/api/nodes/svc/schema/tbl/run') && c[1]?.method === 'POST');
      expect(postCall).toBeDefined();
      expect(postCall![1]).toMatchObject({ method: 'POST' });
      expect(bodyOf(postCall![1])).toEqual({ request_id: expect.stringMatching(UUID), operation: '' });
    });
  });

  it("shows a failed run's failure class and reason under its status", async () => {
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [mkRun({ run_id: 'r1', task_id: 't1', task_status: 'failed', failure_class: 'task', failure_reason: 'exit_code' })],
    }));
    renderPage();
    expect(await screen.findByText('task · exit_code')).toBeInTheDocument();
  });

  it('titles a queued run "waiting for Job capacity"', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [mkRun({ run_id: 'r1', task_id: 't1', task_status: 'queued' })] }));
    renderPage();
    expect(await screen.findByTitle('waiting for Job capacity')).toHaveTextContent('queued');
  });

  it('shows node-history table with kindLabel and computed stats', async () => {
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [
        mkRun({ run_id: 'r1', task_id: 't1', kind: 'cron', task_status: 'succeeded' }),
        mkRun({ run_id: 'r2', task_id: 't2', kind: 'rerun', task_status: 'failed',
                created_at: '2026-05-10T11:00:00Z',
                started_at: '2026-05-10T11:00:05Z',
                completed_at: '2026-05-10T11:02:00Z',
                error_message: 'boom' }),
      ],
    }));
    renderPage();
    expect(await screen.findByText(/^cron run$/i)).toBeInTheDocument();
    expect(await screen.findByText(/^rerun$/i)).toBeInTheDocument();
    expect(await screen.findByText(/50% succeeded/i)).toBeInTheDocument();
  });

  it('says under the schedule of a row why the run built the node, and nothing in a row with no reason', async () => {
    const reason = 'rebuild: dropped by the run of analytics.demo_orders_csv';
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [
        mkRun({ run_id: 'r1', task_id: 't1', schedule_name: 'daily', plan_reason: reason }),
        mkRun({ run_id: 'r2', task_id: 't2', schedule_name: 'hourly', plan_reason: null }),
        mkRun({ run_id: 'r3', task_id: 't3', schedule_name: 'weekly' }),
      ],
    }));
    renderPage();
    const cellOf = (schedule: string) => screen.getByText(schedule).closest('td')!;
    expect(await screen.findByText(reason)).toHaveClass('task-reason');
    expect(cellOf('daily')).toHaveTextContent(`daily${reason}`);
    expect(cellOf('hourly').querySelector('.task-reason')).toBeNull();
    expect(cellOf('weekly').querySelector('.task-reason')).toBeNull();
  });

  it('"Run on an older release" opens the picker dialog', async () => {
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [mkRun({ run_id: 'pick-me' })],
    }));
    renderPage();
    fireEvent.click(await screen.findByRole('button', { name: /run on an older release/i }));
    expect(await screen.findByRole('dialog')).toBeInTheDocument();
    expect(await screen.findByRole('button', { name: /v1 image/i })).toBeInTheDocument();
  });

  it('picking a source run POSTs with source_run_id', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/nodes/svc/schema/tbl/run' && init?.method === 'POST') {
        return jsonResp({ run_id: 'new-r', schedule_name: 'single-node-run-abc12345' });
      }
      return jsonResp({ tasks: [mkRun({ run_id: 'pick-me' })] });
    });
    renderPage();
    fireEvent.click(await screen.findByRole('button', { name: /run on an older release/i }));
    fireEvent.click(await screen.findByRole('button', { name: /v1 image/i }));
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      const postCall = calls.find(c => String(c[0]).includes('/api/nodes/svc/schema/tbl/run') && c[1]?.method === 'POST');
      expect(postCall).toBeDefined();
      expect(postCall![1]).toMatchObject({ method: 'POST' });
      expect(bodyOf(postCall![1])).toEqual({
        request_id: expect.stringMatching(UUID),
        source_run_id: 'pick-me',
        operation: '',
      });
    });
  });

  it('latest button verb tracks the operation select and POSTs the operation', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/run') && init?.method === 'POST') return jsonResp({ run_id: 'r', schedule_name: 's' });
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 4, test_count_known: true });
      return jsonResp({ tasks: [] });
    });
    renderPage();
    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'build' } });
    const btn = await screen.findByRole('button', { name: /build this node/i });
    fireEvent.click(btn);
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      const post = calls.find(c => String(c[0]).endsWith('/run') && c[1]?.method === 'POST');
      expect(bodyOf(post![1])).toEqual({ request_id: expect.stringMatching(UUID), operation: 'build' });
    });
  });

  it('gates only the latest button (not the option or older-release) when the latest topology has known-zero tests', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 0, test_count_known: true });
      return jsonResp({ tasks: [] });
    });
    renderPage();
    const select = await screen.findByLabelText(/operation/i) as HTMLSelectElement;
    // Test stays selectable — an older-release test may still be valid.
    expect((screen.getByRole('option', { name: /test/i }) as HTMLOptionElement).disabled).toBe(false);

    fireEvent.change(select, { target: { value: 'test' } });
    // The latest "Test this node" button is disabled and a hint appears...
    await waitFor(() => expect(screen.getByRole('button', { name: /test this node/i })).toBeDisabled());
    expect(document.querySelector('.info-strip--info')).toBeInTheDocument();
    // ...but the older-release button stays available.
    expect(screen.getByRole('button', { name: /run on an older release/i })).not.toBeDisabled();
  });

  it('allows an older-release test even when the latest topology has no tests', async () => {
    // Regression: the latest test_count must NOT gate the release_of_run path.
    // The backend validates a release_of_run test against the source run's own
    // pinned test_count, so an older-release test stays available (and POSTs
    // operation:test) even when the latest node version has zero tests.
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/run') && init?.method === 'POST') return jsonResp({ run_id: 'r', schedule_name: 's' });
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 0, test_count_known: true });
      return jsonResp({ tasks: [mkRun({ run_id: 'pick-me' })] });
    });
    renderPage();
    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'test' } });
    const olderRelease = await screen.findByRole('button', { name: /run on an older release/i });
    expect(olderRelease).not.toBeDisabled();
    fireEvent.click(olderRelease);
    fireEvent.click(await screen.findByRole('button', { name: /v1 image/i }));
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      const post = calls.find(c => String(c[0]).endsWith('/run') && c[1]?.method === 'POST');
      expect(bodyOf(post![1])).toEqual({ request_id: expect.stringMatching(UUID), source_run_id: 'pick-me', operation: 'test' });
    });
  });

  it('gates the latest test button and shows a hint when test_count is unknown', async () => {
    // An unset test_count (a node predating test_count capture) has no known
    // tests, so it gates the latest test button exactly like a known zero — only
    // a known, positive test_count is runnable. The older-release path stays open.
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 0, test_count_known: false });
      return jsonResp({ tasks: [] });
    });
    renderPage();
    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'test' } });
    await waitFor(() => expect(screen.getByRole('button', { name: /test this node/i })).toBeDisabled());
    expect(document.querySelector('.info-strip--info')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /run on an older release/i })).not.toBeDisabled();
  });

  it('changing the operation select refetches history scoped to that operation', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 4, test_count_known: true });
      return jsonResp({ tasks: [] });
    });
    renderPage();
    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'test' } });
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      const runsCall = calls.find(c => String(c[0]).includes('/runs?operation=test'));
      expect(runsCall).toBeDefined();
    });
  });

  it('shows the build info-strip explaining combined model+test stats when operation is build', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 4, test_count_known: true });
      return jsonResp({ tasks: [] });
    });
    renderPage();
    expect(document.querySelector('.info-strip--info')).toBeNull();
    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'build' } });
    await waitFor(() => {
      expect(screen.getByText(/materializes each model and runs its/i)).toBeInTheDocument();
    });
  });

  it('picking an older release POSTs the selected operation alongside source_run_id', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/run') && init?.method === 'POST') return jsonResp({ run_id: 'r', schedule_name: 's' });
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 4, test_count_known: true });
      return jsonResp({ tasks: [mkRun({ run_id: 'pick-me' })] });
    });
    renderPage();
    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'test' } });
    fireEvent.click(await screen.findByRole('button', { name: /run on an older release/i }));
    fireEvent.click(await screen.findByRole('button', { name: /v1 image/i }));
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      const post = calls.find(c => String(c[0]).endsWith('/run') && c[1]?.method === 'POST');
      expect(bodyOf(post![1])).toEqual({ request_id: expect.stringMatching(UUID), source_run_id: 'pick-me', operation: 'test' });
    });
  });
});

describe('NodeDetailPage — section-header alignment', () => {
  it('renders the section title in .section-header__title', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    renderPage();
    await waitFor(() => {
      const title = document.querySelector('.section-header__title');
      expect(title).not.toBeNull();
      expect(title?.textContent?.trim()).toBe('Node history');
    });
  });

  it('renders the run count in .section-header__count', async () => {
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [
        mkRun({ run_id: 'r1', task_id: 't1' }),
        mkRun({ run_id: 'r2', task_id: 't2' }),
      ],
    }));
    renderPage();
    await waitFor(() => {
      const count = document.querySelector('.section-header__count');
      expect(count).not.toBeNull();
      expect(count?.textContent?.trim()).toBe('2');
    });
  });

  it('renders the metadata summary in .section-header__sub', async () => {
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [
        mkRun({ run_id: 'r1', task_id: 't1', task_status: 'succeeded' }),
      ],
    }));
    renderPage();
    await waitFor(() => {
      const sub = document.querySelector('.section-header__sub');
      expect(sub).not.toBeNull();
      expect(sub?.textContent).toMatch(/succeeded|no terminal runs/);
      expect(sub?.textContent).toMatch(/median/);
    });
  });

  it('shows the median of the last succeeded runs as run-controller tells it, and p95 of the whole times', async () => {
    const took = (i: number, milliseconds: number) => mkRun({
      run_id: `r${i}`, task_id: `t${i}`, created_at: `2026-05-10T10:0${i}:00Z`,
      attempts: [anAttempt({ task_id: `t${i}`, telemetry: telemetryOf([ended('runtime', milliseconds)], milliseconds) })],
    });
    const tasks = [took(3, 100_000), took(2, 10_000), took(1, 10_000), took(0, 10_000)];
    mockFetch.mockImplementation(() => jsonResp({ tasks, medians: MEDIANS }));
    renderPage();
    await waitFor(() => {
      expect(document.querySelector('.section-header__sub')?.textContent)
        .toContain('100% succeeded · median 41.500s (last 10 succeeded runs) · p95 1m 26.500s · last ');
    });
  });

  it('shows a dash for a median and a p95 no run has', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [mkRun({ task_status: 'failed' })] }));
    renderPage();
    await waitFor(() => {
      expect(document.querySelector('.section-header__sub')?.textContent).toContain('0% succeeded · median — · p95 — · last ');
    });
  });

  it('does not render the truly unused classes anywhere', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    const { container } = renderPage();
    await waitFor(() => {
      expect(container.querySelector('.node-stats-summary')).toBeNull();
      expect(container.querySelector('.nodes-log-link')).toBeNull();
    });
  });
});

describe('NodeDetailPage — foundations', () => {
  it('wraps in .page + .page-header (legacy .node-detail-page is gone)', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    const { container } = renderPage();
    await screen.findByText(/svc\.schema\.tbl/);
    expect(container.querySelector('.page')).toBeInTheDocument();
    expect(container.querySelector('.page-header')).toBeInTheDocument();
    expect(container.querySelector('.node-detail-page')).toBeNull();
  });

  it('both action buttons use .btn.btn--secondary (no legacy .rerun-btn)', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    renderPage();
    const runLatest = await screen.findByRole('button', { name: /run this node/i });
    const runOld = await screen.findByRole('button', { name: /run on an older release/i });
    [runLatest, runOld].forEach(btn => {
      expect(btn.className).toMatch(/\bbtn\b/);
      expect(btn.className).toMatch(/\bbtn--secondary\b/);
      expect(btn.className).not.toMatch(/\brerun-btn\b/);
    });
  });

  it('"Run this node" shows past-tense Started with .is-success after click', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/nodes/svc/schema/tbl/run' && init?.method === 'POST') {
        return jsonResp({ run_id: 'new-r', schedule_name: 'single-node-run-abc12345' });
      }
      return jsonResp({ tasks: [] });
    });
    const user = userEvent.setup();
    renderPage();
    const btn = await screen.findByRole('button', { name: /run this node/i });
    await user.click(btn);
    await waitFor(() => {
      expect(btn).toHaveTextContent(/^Started$/);
      expect(btn.className).toMatch(/\bis-success\b/);
    });
  });

  it('error renders as full-width .info-strip--error after a failed POST', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/nodes/svc/schema/tbl/run' && init?.method === 'POST') {
        return jsonResp({ error: 'server blew up' }, 500);
      }
      return jsonResp({ tasks: [] });
    });
    const user = userEvent.setup();
    const { container } = renderPage();
    await user.click(await screen.findByRole('button', { name: /run this node/i }));
    await waitFor(() => {
      const strip = container.querySelector('.info-strip--error');
      expect(strip).toBeInTheDocument();
    });
  });

  it('long error message in the runs table is truncated and expandable', async () => {
    const longError = 'A'.repeat(300) + ' this error message is very long and should be truncated';
    mockFetch.mockImplementation(() => jsonResp({
      tasks: [mkRun({ run_id: 'r-long', task_id: 't-long', task_status: 'failed', error_message: longError })],
    }));
    const user = userEvent.setup();
    renderPage();
    // Wait for the run to appear, then check truncated + toggle
    expect(await screen.findByRole('button', { name: /^more$/i })).toBeInTheDocument();
    // Click "more" to expand
    await user.click(screen.getByRole('button', { name: /^more$/i }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /^less$/i })).toBeInTheDocument();
    });
    // Click "less" to collapse
    await user.click(screen.getByRole('button', { name: /^less$/i }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /^more$/i })).toBeInTheDocument();
    });
  });
});

describe('NodeDetailPage — task timeout', () => {
  const mkSummary = (over: Partial<{ schema_name: string; timeout_seconds: number; timeout_declared: boolean }>) => ({
    project_name: 'svc', schema_name: 'schema', table_name: 'tbl',
    task_count: 1, success_rate_pct: null, median_duration_sec: null, p95_duration_sec: null,
    last_status: null, last_run_at: null, operation: 'run', timeout_seconds: 86400, timeout_declared: false,
    ...over,
  });

  // Answers the node list search like run-controller does: the search term is a
  // case-insensitive exact match on the table name, and nothing else.
  function serveRows(rows: ReturnType<typeof mkSummary>[]) {
    serve(url => {
      const search = (new URL(url, 'http://x').searchParams.get('search') ?? '').toLowerCase();
      const nodes = rows.filter(r => r.table_name.toLowerCase() === search);
      return jsonResp({ total_count: nodes.length, nodes });
    });
  }

  function serve(summary: (url: string) => Promise<Response>) {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.startsWith('/api/nodes?')) return summary(url);
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model' });
      return jsonResp({ tasks: [] });
    });
  }

  it('shows the declared task timeout', async () => {
    serveRows([mkSummary({ timeout_seconds: 28800, timeout_declared: true })]);
    renderPage();
    expect(await screen.findByText('task timeout 8 h · declared')).toBeInTheDocument();
    const calls = mockFetch.mock.calls as unknown as [string][];
    expect(calls.some(c => c[0] === '/api/nodes?project=svc&search=tbl&operation=run')).toBe(true);
  });

  it('shows a declared timeout below one hour in minutes', async () => {
    serveRows([mkSummary({ timeout_seconds: 1800, timeout_declared: true })]);
    renderPage();
    expect(await screen.findByText('task timeout 30 min · declared')).toBeInTheDocument();
  });

  it('shows the install default, with its length, when none is declared', async () => {
    serveRows([mkSummary({ timeout_seconds: 86400, timeout_declared: false })]);
    renderPage();
    expect(await screen.findByText('task timeout 24 h · install default')).toBeInTheDocument();
  });

  it('shows no task timeout when the node has no summary', async () => {
    serveRows([]);
    renderPage();
    await screen.findByText('dbt-model');
    expect(screen.queryByText(/task timeout/)).not.toBeInTheDocument();
  });

  it('shows no task timeout, and still renders the page, when the summary fetch fails', async () => {
    serve(() => Promise.reject(new Error('network down')));
    renderPage();
    await screen.findByText('dbt-model');
    expect(screen.queryByText(/task timeout/)).not.toBeInTheDocument();
  });

  it('shows no task timeout when the summary request is rejected by the server', async () => {
    serve(() => jsonResp({ error: 'boom' }, 502));
    renderPage();
    await screen.findByText('dbt-model');
    expect(screen.queryByText(/task timeout/)).not.toBeInTheDocument();
  });

  it('ignores a summary of another schema with the same table name', async () => {
    serveRows([mkSummary({ schema_name: 'other', timeout_seconds: 28800 })]);
    renderPage();
    await screen.findByText('dbt-model');
    expect(screen.queryByText(/task timeout/)).not.toBeInTheDocument();
  });

  it('picks the matching schema when several nodes share the table name', async () => {
    serveRows([
      mkSummary({ schema_name: 'other', timeout_seconds: 28800, timeout_declared: true }),
      mkSummary({ schema_name: 'schema', timeout_seconds: 7200, timeout_declared: true }),
    ]);
    renderPage();
    expect(await screen.findByText('task timeout 2 h · declared')).toBeInTheDocument();
  });
});

describe('NodeDetailPage — dormant node', () => {
  const summaryRow = (over: Record<string, unknown>) => ({
    project_name: 'svc', schema_name: 'schema', table_name: 'tbl',
    task_count: 0, success_rate_pct: null, median_duration_sec: null, p95_duration_sec: null,
    last_status: null, last_run_at: null, operation: 'run', timeout_seconds: 3600, timeout_declared: false,
    node_type: 'dbt-model', ...over,
  });
  const answerWith = (...rows: ReturnType<typeof summaryRow>[]) => jsonResp({ total_count: rows.length, nodes: rows });

  // Serves the node's meta, its row of the node list and an empty history.
  function serve(row: Record<string, unknown> | null) {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.startsWith('/api/nodes?')) return row ? answerWith(summaryRow(row)) : answerWith();
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 0, test_count_known: true });
      return jsonResp({ tasks: [] });
    });
  }

  it('marks a dormant node dormant beside its type', async () => {
    serve({ dormant: true });
    renderPage();
    const chip = await screen.findByText('dormant');
    expect(chip.className).toBe('info-strip info-strip--neutral info-strip--inline');
    expect(chip.getAttribute('title')).toBe('No schedule tag: you run it by hand. Last run: never.');
    // It follows the node type chip.
    expect(chip.previousElementSibling?.textContent).toBe('dbt-model');
    // A dormant node offers the run the page offers any node.
    expect(screen.getByRole('button', { name: /run this node/i })).toBeEnabled();
  });

  it('does not mark a node with a schedule, or one the node list does not hold', async () => {
    serve({ dormant: false });
    const scheduled = renderPage();
    await screen.findByText('task timeout 1 h · install default');
    expect(screen.queryByText('dormant')).toBeNull();
    scheduled.unmount();

    serve(null);
    renderPage();
    await screen.findByText('dbt-model');
    expect(screen.queryByText('dormant')).toBeNull();
  });

  const WHAT = 'No schedule tag: you run it by hand.';
  const NEVER = `${WHAT} Last run: never.`;
  const chipTitle = () => screen.getByText('dormant').getAttribute('title');

  // Serves the node's meta, an empty history and a run start that succeeds.
  // The nth read of the node list is answered by summaries[n] (the last one
  // answers every read after it); reads() counts the reads.
  function serveSummaries(summaries: Array<(url: string) => Promise<Response>>) {
    let reads = 0;
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.startsWith('/api/nodes?')) return summaries[Math.min(reads++, summaries.length - 1)](url);
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 0, test_count_known: true });
      if (url.endsWith('/run') && init?.method === 'POST') return jsonResp({ run_id: 'new-r', schedule_name: 'single-node-run-abc12345' });
      return jsonResp({ tasks: [] });
    });
    return () => reads;
  }

  const searchOf = (url: string) => new URL(url, 'http://x').searchParams.get('search');

  describe('after a run starts from its page', () => {
    it('shows the last run the started run made, and keeps the chip while the node list answers', async () => {
      const second = deferred();
      const reads = serveSummaries([
        () => answerWith(summaryRow({ dormant: true, last_run_at: null })),
        () => second.promise,
      ]);
      renderPage();
      await screen.findByText('dormant');
      expect(chipTitle()).toBe(NEVER);

      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(reads()).toBe(2));
      // The chip is not reset while the read is in flight.
      expect(chipTitle()).toBe(NEVER);

      await act(async () => {
        second.resolve(await answerWith(summaryRow({ dormant: true, last_run_at: new Date().toISOString() })));
      });
      await waitFor(() => expect(chipTitle()).toBe(`${WHAT} Last run just now.`));
    });

    it.each([
      ['fails', () => Promise.reject(new Error('network down'))],
      ['is refused by the server', () => jsonResp({ error: 'boom' }, 502)],
    ])('keeps the last run it showed when the read after the start %s', async (_why, secondRead) => {
      const twoHoursAgo = new Date(Date.now() - 2 * 3600 * 1000).toISOString();
      const reads = serveSummaries([
        () => answerWith(summaryRow({ dormant: true, last_run_at: twoHoursAgo })),
        secondRead,
      ]);
      renderPage();
      await screen.findByText('dormant');
      expect(chipTitle()).toBe(`${WHAT} Last run 2h ago.`);

      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(reads()).toBe(2));
      await flush();

      expect(chipTitle()).toBe(`${WHAT} Last run 2h ago.`);
    });

    it('applies the answer of an earlier read still in flight when the read after the start fails', async () => {
      const first = deferred();
      const reads = serveSummaries([
        () => first.promise,
        () => Promise.reject(new Error('network down')),
      ]);
      renderPage();
      await screen.findByText('dbt-model');

      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(reads()).toBe(2));
      await flush();

      await act(async () => {
        first.resolve(await answerWith(summaryRow({ dormant: true, last_run_at: null })));
      });

      await waitFor(() => expect(chipTitle()).toBe(NEVER));
    });

    it('keeps the newer answer when an older read of the node list lands after it', async () => {
      const first = deferred();
      const reads = serveSummaries([
        () => first.promise,
        () => answerWith(summaryRow({ dormant: true, last_run_at: new Date().toISOString() })),
      ]);
      renderPage();
      await screen.findByText('dbt-model');

      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(reads()).toBe(2));
      await waitFor(() => expect(chipTitle()).toBe(`${WHAT} Last run just now.`));

      await act(async () => {
        first.resolve(await answerWith(summaryRow({ dormant: true, last_run_at: null })));
      });
      await flush();

      expect(chipTitle()).toBe(`${WHAT} Last run just now.`);
    });
  });

  describe('when the page moves to another node', () => {
    it('drops the chip of the node it left until the new node answers', async () => {
      const twoHoursAgo = new Date(Date.now() - 2 * 3600 * 1000).toISOString();
      const other = deferred();
      serveSummaries([
        url => (searchOf(url) === 'tbl'
          ? answerWith(summaryRow({ dormant: true, last_run_at: twoHoursAgo }))
          : other.promise),
      ]);
      renderWithLinksTo('svc.schema.other');
      await screen.findByText('dormant');
      expect(chipTitle()).toBe(`${WHAT} Last run 2h ago.`);

      fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.other' }));
      await waitFor(() => expect(screen.queryByText('dormant')).toBeNull());

      await act(async () => {
        other.resolve(await answerWith(summaryRow({ table_name: 'other', dormant: true, last_run_at: null })));
      });
      await screen.findByText('dormant');
      expect(chipTitle()).toBe(NEVER);
    });

    it('ignores the late answer of the node it left', async () => {
      const late = deferred();
      serveSummaries([
        url => (searchOf(url) === 'tbl'
          ? late.promise
          : answerWith(summaryRow({ table_name: 'other', dormant: false }))),
      ]);
      renderWithLinksTo('svc.schema.other');

      fireEvent.click(await screen.findByRole('button', { name: 'go to svc.schema.other' }));
      await screen.findByText('task timeout 1 h · install default');

      await act(async () => {
        late.resolve(await answerWith(summaryRow({ dormant: true, last_run_at: new Date().toISOString() })));
      });
      await flush();

      expect(screen.queryByText('dormant')).toBeNull();
    });

    it('ignores the late answer of the node it left when the new name has no table', async () => {
      const late = deferred();
      serveSummaries([() => late.promise]);
      renderWithLinksTo('svc.schema');

      fireEvent.click(await screen.findByRole('button', { name: 'go to svc.schema' }));
      await screen.findByText('svc.schema');

      await act(async () => {
        late.resolve(await answerWith(summaryRow({ dormant: true, last_run_at: new Date().toISOString() })));
      });
      await flush();

      expect(screen.queryByText('dormant')).toBeNull();
      expect(screen.queryByText(/task timeout/)).toBeNull();
    });
  });

  describe('when a run starts for a node the page has left', () => {
    const twoHoursAgo = () => new Date(Date.now() - 2 * 3600 * 1000).toISOString();

    // Serves the nodes svc.schema.tbl and svc.schema.other: each one's row of
    // the node list (tbl last ran 2 h ago, other never) and its history (one
    // run whose image tag names the node), and a run start for each. The start
    // of tbl is answered by startOfTbl(n) for the nth start of any node, that
    // of other by startOfOther(n), which succeeds by default. reads names the
    // node of each read, in order, and startIds the request id of each start.
    function serveTwoNodes(
      startOfTbl: (nth: number) => Promise<Response>,
      startOfOther: (nth: number) => Promise<Response> = () => jsonResp({ run_id: 'other-r', schedule_name: 'single-node-run-0a0b0c0d' }),
    ) {
      const reads = { summary: [] as string[], history: [] as string[] };
      const startIds: string[] = [];
      mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        if (url.startsWith('/api/nodes?')) {
          const table = searchOf(url) ?? '';
          reads.summary.push(table);
          return answerWith(summaryRow({
            table_name: table, dormant: true, last_run_at: table === 'tbl' ? twoHoursAgo() : null,
          }));
        }
        const history = /^\/api\/nodes\/svc\/schema\/([^/]+)\/runs\?/.exec(url);
        if (history) {
          reads.history.push(history[1]);
          return jsonResp({ tasks: [{ ...mkRun({}), image_tag: `${history[1]}-image` }] });
        }
        if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 0, test_count_known: true });
        if (url.endsWith('/run') && init?.method === 'POST') {
          startIds.push(bodyOf(init).request_id as string);
          return url.includes('/schema/tbl/') ? startOfTbl(startIds.length) : startOfOther(startIds.length);
        }
        return jsonResp({ tasks: [] });
      });
      return { reads, startIds };
    }
    const started = () => jsonResp({ run_id: 'tbl-r', schedule_name: 'single-node-run-abc12345' });

    // Presses Run on tbl, whose start the test answers later, and moves the
    // page to other once other's history shows.
    async function pressRunOnTblThenMoveToOther() {
      await screen.findByText('tbl-image');
      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.other' }));
      await screen.findByText('other-image');
      await waitFor(() => expect(chipTitle()).toBe(NEVER));
    }

    it('does not replace the history of the node the page shows with that of the node left', async () => {
      const start = deferred();
      const { reads } = serveTwoNodes(() => start.promise);
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      await act(async () => { start.resolve(await started()); });
      await flush();

      expect(screen.getByText('other-image')).toBeInTheDocument();
      expect(screen.queryByText('tbl-image')).toBeNull();
      expect(reads.history.filter(t => t === 'tbl')).toHaveLength(1);
    });

    it('does not replace the dormant chip of the node the page shows with that of the node left', async () => {
      const start = deferred();
      const { reads } = serveTwoNodes(() => start.promise);
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      await act(async () => { start.resolve(await started()); });
      await flush();

      expect(chipTitle()).toBe(NEVER);
      expect(reads.summary.filter(t => t === 'tbl')).toHaveLength(1);
    });

    it('leaves the run button of the node the page shows idle while and after the start of the node left', async () => {
      const start = deferred();
      serveTwoNodes(() => start.promise);
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      const runButton = () => screen.getByRole('button', { name: /^(Run this node|Starting…|Started)$/ });
      expect(runButton()).toHaveTextContent(/^Run this node$/);
      expect(runButton()).toBeEnabled();

      await act(async () => { start.resolve(await started()); });
      await flush();

      expect(runButton()).toHaveTextContent(/^Run this node$/);
      expect(runButton()).toBeEnabled();
    });

    it('shows no error of the start of the node left on the node the page shows', async () => {
      const start = deferred();
      serveTwoNodes(() => start.promise);
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      await act(async () => { start.resolve(await jsonResp({ error: 'tbl is locked' }, 409)); });
      await flush();

      expect(screen.queryByText('tbl is locked')).toBeNull();
    });

    it('still settles the request id of a start of the node left that the server refused, so a later press of that node is a new action', async () => {
      const start = deferred();
      const { startIds } = serveTwoNodes(nth => (nth === 1 ? start.promise : started()));
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();
      // A refusal is the server's final word, and leaves the button of tbl enabled when the page comes back.
      await act(async () => { start.resolve(await jsonResp({ error: 'tbl is busy' }, 409)); });
      await flush();

      fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.tbl' }));
      await screen.findByText('tbl-image');
      await waitFor(() => expect(chipTitle()).toBe(`${WHAT} Last run 2h ago.`));
      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(startIds).toHaveLength(2));

      expect(startIds[1]).toMatch(UUID);
      expect(startIds[1]).not.toBe(startIds[0]);
    });

    it('keeps the request id of the open press of the node shown when the start of the node left answers', async () => {
      const startOfTbl = deferred();
      // The first start of other is refused with a 502, which leaves its request open.
      const { startIds } = serveTwoNodes(
        () => startOfTbl.promise,
        nth => (nth === 2 ? jsonResp({ error: 'bad gateway' }, 502) : started()),
      );
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(startIds).toHaveLength(2));
      await screen.findByText('bad gateway');

      await act(async () => { startOfTbl.resolve(await started()); });
      await flush();
      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(startIds).toHaveLength(3));

      // The retry of the press on other is the same request, not a second run.
      expect(startIds[2]).toBe(startIds[1]);
      expect(startIds[1]).not.toBe(startIds[0]);
    });

    it.each([
      ['is lost', (start: ReturnType<typeof deferred>) => start.reject(new Error('lost'))],
      ['is answered with a 502', async (start: ReturnType<typeof deferred>) => start.resolve(await jsonResp({ error: 'bad gateway' }, 502))],
    ])('keeps the request id of a start of the node left that %s, so the press repeated on return is a retry', async (_how, settle) => {
      const start = deferred();
      const { startIds } = serveTwoNodes(() => start.promise);
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      await act(async () => { await settle(start); });
      await flush();
      fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.tbl' }));
      await screen.findByText('tbl-image');
      await waitFor(() => expect(chipTitle()).toBe(`${WHAT} Last run 2h ago.`));
      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
      await waitFor(() => expect(startIds).toHaveLength(2));

      expect(startIds[1]).toBe(startIds[0]);
    });

    it('shows the press of a node still in flight when the page comes back to it', async () => {
      const start = deferred();
      serveTwoNodes(() => start.promise);
      renderWithLinksTo('svc.schema.other', 'svc.schema.tbl');
      await pressRunOnTblThenMoveToOther();

      fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.tbl' }));
      await screen.findByText('tbl-image');
      const runButton = () => screen.getByRole('button', { name: /^(Run this node|Starting…|Started)$/ });
      await waitFor(() => expect(runButton()).toHaveTextContent(/^Starting…$/));
      expect(runButton()).toBeDisabled();

      await act(async () => { start.resolve(await started()); });
      await waitFor(() => expect(runButton()).toHaveTextContent(/^Started$/));
    });
  });
});

describe('NodeDetailPage back link', () => {
  it('returns to the schedule (run mode) when from = schedule/run', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/runs')) return jsonResp({ tasks: [] });
      return jsonResp({});
    });
    renderPage({ type: 'schedule', name: 'daily', mode: 'run' });
    const back = await screen.findByRole('button', { name: /back to daily/i });
    fireEvent.click(back);
    await waitFor(() => expect(screen.getByText('RUN MODE')).toBeInTheDocument());
  });

  it('returns to the schedule (latest mode) when from = schedule/latest', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/runs')) return jsonResp({ tasks: [] });
      return jsonResp({});
    });
    renderPage({ type: 'schedule', name: 'daily', mode: 'latest' });
    const back = await screen.findByRole('button', { name: /back to daily/i });
    fireEvent.click(back);
    await waitFor(() => expect(screen.getByText('LATEST MODE')).toBeInTheDocument());
  });

  it('defaults to the Nodes tab on a deep link with no state', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/runs')) return jsonResp({ tasks: [] });
      return jsonResp({});
    });
    renderPage();
    const back = await screen.findByRole('button', { name: /back to nodes/i });
    fireEvent.click(back);
    await waitFor(() => expect(screen.getByText('NODES TAB')).toBeInTheDocument());
  });
});

describe('NodeDetailPage — operation the address names', () => {
  it('initializes the operation selector from the address and fetches operation=test first', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({});
      return jsonResp({ tasks: [] });
    });
    renderPage(undefined, 'test');
    const select = await screen.findByLabelText(/operation/i) as HTMLSelectElement;
    expect(select.value).toBe('test');
    await waitFor(() => {
      const calls = mockFetch.mock.calls as unknown as [string, RequestInit?][];
      expect(calls.some(c => String(c[0]).includes('/runs?operation=test'))).toBe(true);
    });
  });

  it('falls back to run when the address names an operation the page does not know', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({});
      return jsonResp({ tasks: [] });
    });
    renderPage(undefined, 'bogus');
    const select = await screen.findByLabelText(/operation/i) as HTMLSelectElement;
    expect(select.value).toBe('run');
  });

  it('carries both the back-link "from" and the operation together', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({});
      return jsonResp({ tasks: [] });
    });
    renderPage({ type: 'schedule', name: 'daily', mode: 'run' }, 'build');
    expect(await screen.findByRole('button', { name: /back to daily/i })).toBeInTheDocument();
    const select = await screen.findByLabelText(/operation/i) as HTMLSelectElement;
    expect(select.value).toBe('build');
  });

  it('writes the operation a person picks into the address, and none for Run', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) =>
      jsonResp(String(input).endsWith('/meta') ? {} : { tasks: [] }));
    renderPage({ type: 'schedule', name: 'daily', mode: 'run' }, 'test');
    const select = await screen.findByLabelText(/operation/i);

    await userEvent.selectOptions(select, 'build');
    expect(select).toHaveValue('build');
    expect(address).toBe('/node/svc.schema.tbl?operation=build');

    await userEvent.selectOptions(select, 'run');
    expect(select).toHaveValue('run');
    expect(address).toBe('/node/svc.schema.tbl');

    // The page still knows the place it was opened from.
    await userEvent.click(screen.getByRole('button', { name: /back to daily/i }));
    expect(screen.getByText('RUN MODE')).toBeInTheDocument();
  });

  it('keeps the operation when another tab of the page opens', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) =>
      jsonResp(String(input).endsWith('/meta') ? {} : { tasks: [] }));
    renderPage();
    const select = await screen.findByLabelText(/operation/i);
    await userEvent.selectOptions(select, 'test');

    await userEvent.click(screen.getByRole('tab', { name: /data contract/i }));

    expect(select).toHaveValue('test');
    expect(address).toBe('/node/svc.schema.tbl?operation=test&tab=data-contract');
  });

  it('reads the history of the operation it shows when Back changes it before the run has started', async () => {
    const post = deferred();
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (init?.method === 'POST') return post.promise;
      if (url.endsWith('/meta')) return jsonResp({});
      return jsonResp({ tasks: [mkRun({ image_tag: url.includes('operation=build') ? 'build-img' : 'run-img' })] });
    });
    renderPage();
    const select = await screen.findByLabelText(/operation/i);
    await userEvent.click(screen.getByRole('tab', { name: /data contract/i }));
    await userEvent.selectOptions(select, 'build');
    await userEvent.click(screen.getByRole('button', { name: /build this node/i }));

    await userEvent.click(screen.getByRole('button', { name: 'browser back' }));
    expect(select).toHaveValue('run');
    expect(await screen.findByText('run-img')).toBeInTheDocument();
    await act(async () => { post.resolve(await jsonResp({ run_id: 'new' })); });
    await flush();

    expect(screen.getByText('run-img')).toBeInTheDocument();
    expect(screen.queryByText('build-img')).toBeNull();
  });
});

describe('NodeDetailPage — history fetch race guard', () => {
  function deferred<T>() {
    let resolve!: (v: T) => void;
    const promise = new Promise<T>(res => { resolve = res; });
    return { promise, resolve };
  }

  it('a stale slow run response does not overwrite a newer test response', async () => {
    const runDeferred = deferred<Response>();
    const testDeferred = deferred<Response>();
    const runResp = { tasks: [mkRun({ run_id: 'r-run', task_id: 't-run' })].map(r => ({ ...r, image_tag: 'run-img' })) };
    const testResp = { tasks: [mkRun({ run_id: 'r-test', task_id: 't-test' })].map(r => ({ ...r, image_tag: 'test-img' })) };

    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/runs?operation=run')) return runDeferred.promise;
      if (url.includes('/runs?operation=test')) return testDeferred.promise;
      if (url.endsWith('/meta')) return jsonResp({});
      return jsonResp({ tasks: [] });
    });

    renderPage();
    await waitFor(() => {
      expect(mockFetch.mock.calls.some(c => String(c[0]).includes('/runs?operation=run'))).toBe(true);
    });

    fireEvent.change(await screen.findByLabelText(/operation/i), { target: { value: 'test' } });
    await waitFor(() => {
      expect(mockFetch.mock.calls.some(c => String(c[0]).includes('/runs?operation=test'))).toBe(true);
    });

    // Newer (test) request resolves first...
    testDeferred.resolve({ ok: true, json: async () => testResp } as Response);
    await waitFor(() => expect(screen.getByText('test-img')).toBeInTheDocument());

    // ...then the older, now-stale (run) request resolves. Without the
    // generation guard this would clobber the correct test-img row.
    runDeferred.resolve({ ok: true, json: async () => runResp } as Response);
    await new Promise(r => setTimeout(r, 0));
    expect(screen.getByText('test-img')).toBeInTheDocument();
    expect(screen.queryByText('run-img')).toBeNull();
  });
});

describe('NodeDetailPage — brand header', () => {
  it('starts the header with the brand, before the back link', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [] }));
    const { container } = renderPage();
    await screen.findByText(/svc\.schema\.tbl/);

    const header = container.querySelector('.page-header')!;
    const brand = header.querySelector('a.brand');
    expect(brand).toHaveAttribute('href', '/');
    const back = header.querySelector('.detail-back-link')!;
    expect(brand!.compareDocumentPosition(back) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });
});

// metaAndRuns answers the node's meta, its history and a run POST. The plan
// of a full refresh cannot be read, so its dialog shows the line it shows
// without one (full-refresh-dialog.test.tsx covers the plan).
function metaAndRuns(nodeType: string, runs: unknown[] = [], meta: { inactive?: boolean; test_count?: number; test_count_known?: boolean } = {}) {
  return (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.toString();
    if (url.endsWith('/meta')) return jsonResp({ node_type: nodeType, test_count: 1, test_count_known: true, ...meta });
    if (url.includes('/run-preview?')) return jsonResp({ error: 'unavailable' }, 500);
    if (url.endsWith('/run') && init?.method === 'POST') return jsonResp({ run_id: 'fr', schedule_name: 'single-node-run-00ff00ff' });
    return jsonResp({ tasks: runs });
  };
}

describe('NodeDetailPage full refresh', () => {
  it.each(['dbt-model', 'dbt-seed'])('offers Full refresh for %s', async (nt) => {
    mockFetch.mockImplementation(metaAndRuns(nt));
    renderPage();
    const select = await screen.findByLabelText(/operation/i);
    await waitFor(() => expect(screen.getByRole('option', { name: /full refresh/i })).toBeInTheDocument());
    expect(select).toBeInTheDocument();
  });

  it.each(['dbt-snapshot', 'python-node', 'python-csv', 'dbt-test'])('hides Full refresh for %s', async (nt) => {
    mockFetch.mockImplementation(metaAndRuns(nt));
    renderPage();
    await screen.findByText(nt);
    expect(screen.queryByRole('option', { name: /full refresh/i })).toBeNull();
  });

  it.each([
    ['run', 'Run this node'],
    ['test', 'Test this node'],
    ['build', 'Build this node'],
    ['full_refresh', 'Full refresh this node'],
  ])('names the %s action in plain words, with no glyph', async (operation, label) => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model'));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), operation);
    expect(screen.getByRole('button', { name: label })).toBeInTheDocument();
  });

  it('names the older-release action in plain words, with no glyph', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model'));
    renderPage();
    expect(await screen.findByRole('button', { name: 'Run on an older release…' })).toBeInTheDocument();
  });

  it('asks for confirmation and only POSTs full_refresh after confirming', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model'));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    await userEvent.click(screen.getByRole('button', { name: /full refresh this node/i }));

    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent(/dropped and built again from scratch/i);
    expect(screen.getByRole('button', { name: /cancel/i })).toHaveFocus();
    const posts = () => (mockFetch.mock.calls as unknown as [string, RequestInit?][])
      .filter(c => String(c[0]).endsWith('/run') && c[1]?.method === 'POST');
    expect(posts()).toHaveLength(0);

    await confirmFullRefresh();
    await waitFor(() => expect(posts()).toHaveLength(1));
    expect(bodyOf(posts()[0][1])).toEqual({ request_id: expect.stringMatching(UUID), operation: 'full_refresh' });
  });

  it('cancelling the dialog sends nothing', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-seed'));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    await userEvent.click(screen.getByRole('button', { name: /full refresh this node/i }));
    await userEvent.click(await screen.findByRole('button', { name: /cancel/i }));
    expect(screen.queryByRole('dialog')).toBeNull();
    const posted = (mockFetch.mock.calls as unknown as [string, RequestInit?][]).some(c => c[1]?.method === 'POST');
    expect(posted).toBe(false);
  });

  it('fetches run history while Full refresh is selected and badges full-refresh rows', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [mkRun({ task_id: 'fr1', kind: 'single_node_run' }) , { ...mkRun({ task_id: 'fr2' }), operation: 'full_refresh' }]));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    const runsFetchesBefore = (mockFetch.mock.calls as unknown as [string][])
      .filter(c => String(c[0]).includes('/runs?')).length;
    expect(runsFetchesBefore).toBeGreaterThan(0);
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    const urls = (mockFetch.mock.calls as unknown as [string][]).map(c => String(c[0]));
    expect(urls.some(u => u.includes('/runs?operation=full_refresh'))).toBe(false);
    // Full refresh keeps the history on the run dimension, so selecting it
    // triggers no further history fetch.
    expect(urls.filter(u => u.includes('/runs?')).slice(runsFetchesBefore).length).toBe(0);
    expect(await screen.findByText(/^full refresh$/i, { selector: '.pill-sm' })).toBeInTheDocument();
  });

  it('shows Run when the address names full_refresh and the node does not support it', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-snapshot'));
    renderPage(undefined, 'full_refresh');
    await screen.findByText('dbt-snapshot');
    await waitFor(() => expect((screen.getByLabelText(/operation/i) as HTMLSelectElement).value).toBe('run'));
    expect(screen.getByRole('button', { name: /run this node/i })).toBeInTheDocument();
  });

  const runPosts = () => (mockFetch.mock.calls as unknown as [string, RequestInit?][])
    .filter(c => String(c[0]).endsWith('/run') && c[1]?.method === 'POST');

  it('confirms a full refresh of an older release before POSTing source_run_id', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [mkRun({ run_id: 'pick-me' })]));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    await userEvent.click(screen.getByRole('button', { name: /run on an older release/i }));
    await userEvent.click(await screen.findByRole('button', { name: /v1 image/i }));

    expect(await screen.findByRole('dialog')).toHaveTextContent(/full refresh svc\.schema\.tbl\?/i);
    expect(runPosts()).toHaveLength(0);
    await waitFor(() => expect(mockFetch.mock.calls.map(c => String(c[0])))
      .toContain('/api/nodes/svc/schema/tbl/run-preview?operation=full_refresh&source_run_id=pick-me'));

    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(1));
    expect(JSON.parse(String(runPosts()[0][1]!.body))).toEqual({ request_id: expect.stringMatching(UUID), source_run_id: 'pick-me', operation: 'full_refresh' });
  });

  it('names the picked image in the full refresh confirmation', async () => {
    const picked = { ...mkRun({ run_id: 'pick-me', created_at: '2026-04-02T08:30:00Z' }), image_tag: 'v7' };
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [picked]));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    await userEvent.click(screen.getByRole('button', { name: /run on an older release/i }));
    await userEvent.click(await screen.findByRole('button', { name: /v7 image/i }));

    const dialog = await screen.findByRole('dialog');
    const when = new Date('2026-04-02T08:30:00Z').toLocaleString();
    expect(dialog).toHaveTextContent(`Rebuilds from the release of the run on ${when} (image v7).`);
    expect(screen.getByRole('button', { name: /^cancel$/i })).toHaveFocus();
  });

  it('shows no source line when the full refresh runs the latest version', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [mkRun({ run_id: 'pick-me' })]));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    await userEvent.click(screen.getByRole('button', { name: /full refresh this node/i }));

    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent(/full refresh svc\.schema\.tbl\?/i);
    expect(dialog).not.toHaveTextContent(/rebuilds from the release/i);
  });

  it('POSTs full_refresh even if the operation select changes while the dialog is open', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model'));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    await userEvent.click(screen.getByRole('button', { name: /full refresh this node/i }));
    await screen.findByRole('dialog');

    fireEvent.change(screen.getByLabelText(/operation/i), { target: { value: 'run' } });
    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(1));
    expect(JSON.parse(String(runPosts()[0][1]!.body))).toEqual({ request_id: expect.stringMatching(UUID), operation: 'full_refresh' });
  });

  it.each([
    ['meta never resolves', () => new Promise<Response>(() => {})],
    ['meta fails', () => jsonResp({ error: 'boom' }, 500)],
  ])('disables both buttons for a navigated-in full_refresh while the node type is unknown (%s)', async (_n, metaResp) => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return metaResp();
      return jsonResp({ tasks: [] });
    });
    renderPage(undefined, 'full_refresh');
    const fullRefresh = await screen.findByRole('button', { name: /full refresh this node/i });
    expect(fullRefresh).toBeDisabled();
    expect(screen.getByRole('button', { name: /run on an older release/i })).toBeDisabled();
    fireEvent.click(fullRefresh);
    expect(screen.queryByRole('dialog')).toBeNull();
    expect(runPosts()).toHaveLength(0);
  });
  it('offers a full refresh of a retired node from an older release only', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [mkRun({ run_id: 'old-run' })], { inactive: true }));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');

    const latest = screen.getByRole('button', { name: /full refresh this node/i });
    expect(latest).toBeDisabled();
    expect(screen.getByText(/no longer active in the topology/i)).toBeInTheDocument();
    fireEvent.click(latest);
    expect(screen.queryByRole('dialog')).toBeNull();

    const olderRelease = screen.getByRole('button', { name: /run on an older release/i });
    expect(olderRelease).toBeEnabled();
    await userEvent.click(olderRelease);
    await userEvent.click(await screen.findByRole('button', { name: /v1 image/i }));
    expect(await screen.findByRole('dialog')).toHaveTextContent(/full refresh svc\.schema\.tbl\?/i);
    expect(runPosts()).toHaveLength(0);

    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(1));
    expect(JSON.parse(String(runPosts()[0][1]!.body))).toEqual({ request_id: expect.stringMatching(UUID), source_run_id: 'old-run', operation: 'full_refresh' });
  });

  it.each([
    ['run', /run this node/i],
    ['test', /test this node/i],
    ['build', /build this node/i],
    ['full_refresh', /full refresh this node/i],
  ])('disables the latest %s action for a retired node and keeps the older-release button', async (op, name) => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [mkRun({ run_id: 'old-run' })], { inactive: true }));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), op);

    expect(screen.getByRole('button', { name })).toBeDisabled();
    expect(screen.getByRole('button', { name: /run on an older release/i })).toBeEnabled();
    expect(screen.getAllByText(/no longer active in the topology/i)).toHaveLength(1);
  });

  it('shows only the inactive strip, not the no-tests strip, for a retired node with no tests', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model', [], { inactive: true, test_count: 0, test_count_known: true }));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'test');

    expect(screen.getByRole('button', { name: /test this node/i })).toBeDisabled();
    expect(screen.queryByText(/has no tests/i)).toBeNull();
    expect(screen.getAllByText(/no longer active in the topology/i)).toHaveLength(1);
  });

  it('keeps the latest full refresh button enabled for an active node', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-seed', [], { inactive: false }));
    renderPage();
    await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
    await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
    expect(screen.getByRole('button', { name: /full refresh this node/i })).toBeEnabled();
    expect(screen.queryByText(/no longer active in the topology/i)).toBeNull();
  });
});

describe('NodeDetailPage — request id', () => {
  // Answers each run POST with the next reply (a rejection for a request that
  // got no answer) and returns the request ids the POSTs carried.
  // readHistory, when given, answers the node's history reads in place of
  // history.
  function installRun(
    replies: Array<'timeout' | { status: number; body: unknown }>,
    history: unknown[] = [],
    readHistory?: () => Promise<Response>,
  ) {
    const ids: string[] = [];
    let n = 0;
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/nodes/svc/schema/tbl/run' && init?.method === 'POST') {
        ids.push(JSON.parse(String(init.body)).request_id);
        const reply = replies[n++];
        if (reply === 'timeout') return Promise.reject(new Error('timeout'));
        return jsonResp(reply.body, reply.status);
      }
      if (readHistory && url.includes('/runs?operation=')) return readHistory();
      return jsonResp({ tasks: history });
    });
    return ids;
  }

  it('NodeDetailPage run: the body carries a request id', async () => {
    const ids = installRun([{ status: 200, body: { run_id: 'new-r', schedule_name: 's' } }]);
    renderPage();

    fireEvent.click(await screen.findByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(1));
    expect(ids[0]).toMatch(UUID);
  });

  it('requestId: a press after a timeout is a retry and sends the same id', async () => {
    const ids = installRun(['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }]);
    renderPage();

    fireEvent.click(await screen.findByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);
  });

  it('requestId: a press that asks for another image after a timeout mints a new id', async () => {
    const ids = installRun(
      ['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }],
      [mkRun({ run_id: 'pick-me' })],
    );
    renderPage();

    fireEvent.click(await screen.findByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    fireEvent.click(screen.getByRole('button', { name: /run on an older release/i }));
    fireEvent.click(await screen.findByRole('button', { name: /v1 image/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toMatch(UUID);
    expect(ids[1]).not.toBe(ids[0]);
  });

  it('requestId: a press hours after an unanswered one, with no newer single-node run in the history, is a retry with the same id', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const ids = installRun(
        ['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }],
        [mkRun({ run_id: 'r1', kind: 'single_node_run' })],
      );
      renderPage();

      fireEvent.click(await screen.findByRole('button', { name: /run this node/i }));
      await screen.findByText('Request failed — please try again');
      vi.setSystemTime(Date.now() + 6 * 60 * 60 * 1000);
      fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

      await waitFor(() => expect(ids).toHaveLength(2));
      expect(ids[1]).toBe(ids[0]);
    } finally {
      vi.useRealTimers();
    }
  });

  // Lets the reads in flight land.
  const settle = () => act(async () => { await new Promise(r => setTimeout(r, 0)); });

  // The history is read again when the operation changes; a round trip
  // through another operation reads it as it now is.
  async function roundTripOperation() {
    const reads = () => mockFetch.mock.calls.filter(([u]) => String(u).includes('/runs?operation=run')).length;
    const before = reads();
    fireEvent.change(screen.getByLabelText(/operation/i), { target: { value: 'test' } });
    fireEvent.change(screen.getByLabelText(/operation/i), { target: { value: 'run' } });
    await waitFor(() => expect(reads()).toBeGreaterThan(before));
    await settle();
    await screen.findByRole('button', { name: /run this node/i });
  }

  // The history read again shows run as the newest.
  async function rereadHistory(newestFirst: unknown[], run: unknown) {
    newestFirst.unshift(run);
    await roundTripOperation();
  }

  it('requestId: a press after the history shows a single-node run newer than the unanswered press saw is a new action', async () => {
    const history = [mkRun({ run_id: 'r1', kind: 'single_node_run' })];
    const ids = installRun(['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }], history);
    renderPage();
    await screen.findByRole('button', { name: /run this node/i });
    await settle();

    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    await rereadHistory(history, mkRun({ run_id: 'r2', kind: 'single_node_run' }));
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toMatch(UUID);
    expect(ids[1]).not.toBe(ids[0]);
  });

  it('requestId: a newer cron run in the history is not the outcome of the press, so its retry keeps the id', async () => {
    const history = [mkRun({ run_id: 'r1', kind: 'single_node_run' })];
    const ids = installRun(['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }], history);
    renderPage();
    await screen.findByRole('button', { name: /run this node/i });
    await settle();

    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    await rereadHistory(history, mkRun({ run_id: 'cron-2', kind: 'cron' }));
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);
  });

  it('requestId: a history read that fails after an unanswered press is not a newer run, so its retry keeps the id', async () => {
    let history: Promise<Response> = jsonResp({ tasks: [mkRun({ run_id: 'r1', kind: 'single_node_run' })] });
    const ids = installRun(
      ['timeout', 'timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }],
      [],
      () => history,
    );
    renderPage();
    await screen.findByRole('button', { name: /run this node/i });
    await settle();

    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    history = Promise.reject(new Error('network down'));
    history.catch(() => {});
    await roundTripOperation();
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);

    // The history is readable again and shows a single-node run newer than r1.
    await screen.findByText('Request failed — please try again');
    history = jsonResp({ tasks: [mkRun({ run_id: 'r2', kind: 'single_node_run' }), mkRun({ run_id: 'r1', kind: 'single_node_run' })] });
    await roundTripOperation();
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await waitFor(() => expect(ids).toHaveLength(3));
    expect(ids[2]).toMatch(UUID);
    expect(ids[2]).not.toBe(ids[0]);
  });

  it('requestId: a history read answered with an error is not a newer run, so its retry keeps the id', async () => {
    let history: Promise<Response> = jsonResp({ tasks: [mkRun({ run_id: 'r1', kind: 'single_node_run' })] });
    const ids = installRun(['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }], [], () => history);
    renderPage();
    await screen.findByRole('button', { name: /run this node/i });
    await settle();

    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    history = jsonResp({ error: 'run-controller unavailable' }, 503);
    await roundTripOperation();
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);
  });

  it('requestId: a single-node run pushed out of the history window by cron runs is not a newer run', async () => {
    const history: unknown[] = [mkRun({ run_id: 'r1', kind: 'single_node_run' })];
    const ids = installRun(['timeout', { status: 200, body: { run_id: 'new-r', schedule_name: 's' } }], history);
    renderPage();
    await screen.findByRole('button', { name: /run this node/i });
    await settle();

    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await screen.findByText('Request failed — please try again');
    history.splice(0, history.length, mkRun({ run_id: 'cron-2', kind: 'cron' }), mkRun({ run_id: 'cron-1', kind: 'cron' }));
    await roundTripOperation();
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toBe(ids[0]);
  });

  it('requestId: a press after the server answered mints a new id', async () => {
    const ids = installRun([
      { status: 409, body: { error: 'schedule already has an active run' } },
      { status: 200, body: { run_id: 'new-r', schedule_name: 's' } },
    ]);
    renderPage();

    fireEvent.click(await screen.findByRole('button', { name: /run this node/i }));
    await screen.findByText('schedule already has an active run');
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));

    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[1]).toMatch(UUID);
    expect(ids[1]).not.toBe(ids[0]);
  });
});

describe("NodeDetailPage — where the time of each attempt went", () => {
  afterEach(() => { vi.useRealTimers(); });

  function serve(...tasks: ReturnType<typeof mkRun>[]) {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/attempts/t1/0/queries') return jsonResp(DBT_QUERIES);
      return jsonResp(url.includes('/runs?') ? { tasks } : {});
    });
  }
  const rowOf = async (kind: string) => (await screen.findByText(kind)).closest('tr')!;
  // What stays on one line of the time of a system.
  const partsOf = (cell: Element) => Array.from(cell.querySelectorAll('.nodes-ts__part'), (part) => part.textContent);
  const failedAttempt = anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN });
  const startingAttempt = anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START });

  it('has a column for the time a task took and one for the part of each system', async () => {
    serve(mkRun({ attempts: [anAttempt({ telemetry: EVERY_STAGE_KNOWN })] }));
    renderPage();
    const row = await rowOf('Cron run');
    expect(screen.getAllByRole('columnheader').map((th) => th.textContent)).toEqual([
      'Run created', 'Kind', 'Status', 'Attempt', 'Time', 'continuo', 'Kubernetes', 'dbt', 'warehouse',
      'Image tag', 'Logs',
    ]);
    expect(cellsOf(row).slice(1))
      .toEqual(['Cron run', 'succeeded', '1', '48.300s', '2.920s', '3.380s', '6.400s', '35.600s', 'v1', 'logs']);
  });

  it('says "no breakdown", and gives the warehouse no time, when nobody told how the runtime splits', async () => {
    serve(mkRun({ attempts: [anAttempt({ telemetry: NO_BREAKDOWN })] }));
    renderPage();
    const row = await rowOf('Cron run');
    expect(cellsOf(row).slice(4, 9))
      .toEqual(['48.300s', '2.920s', '3.380s', '42.000s (no breakdown)', 'no breakdown']);
    expect(partsOf(row.children[7])).toEqual(['42.000s', '(no breakdown)']);
  });

  it('names the runtime of each run after the type the node had then, and heads the column with both as "runtime"', async () => {
    const ran = (id: string, kind: string, node_type: string) => (
      mkRun({ run_id: id, task_id: id, kind, node_type, attempts: [anAttempt({ task_id: id, telemetry: NO_BREAKDOWN })] })
    );
    serve(ran('t3', 'cron', 'python-node'), ran('t2', 'manual', 'dbt-model'), ran('t1', 'rerun', ''));
    const { container } = renderPage();
    const runtimeOf = async (kind: string) => (
      within(await rowOf(kind)).getByRole('img').getAttribute('aria-label')!.split('; ')[2]
    );
    expect(await runtimeOf('Cron run')).toBe('Python (no breakdown) 42.000s');
    expect(await runtimeOf('Manual run')).toBe('dbt (no breakdown) 42.000s');
    expect(await runtimeOf('Rerun')).toBe('runtime (no breakdown) 42.000s');
    expect(screen.getByRole('columnheader', { name: 'runtime' })).toBeInTheDocument();
    expect(Array.from(container.querySelectorAll('.section-header .system-name'), (name) => name.textContent))
      .toEqual(['continuo', 'Kubernetes', 'runtime (no breakdown)', 'warehouse']);

    fireEvent.click(await rowOf('Manual run'));
    expect(screen.getByRole('columnheader', { name: 'dbt' })).toBeInTheDocument();
  });

  it('draws one bar per run above the table, with the median', async () => {
    vi.stubGlobal('WebSocket', FakeSocket);
    const tasks = [
      mkRun({ run_id: 'r2', task_id: 't2', kind: 'manual', task_status: 'running', attempts: [anAttempt({ task_id: 't2', status: 'running', telemetry: IN_RUNTIME })] }),
      mkRun({ attempts: [anAttempt({ telemetry: EVERY_STAGE_KNOWN })] }),
    ];
    mockFetch.mockImplementation((input: RequestInfo | URL) => jsonResp(String(input).includes('/runs?') ? { tasks, medians: MEDIANS } : {}));
    renderPage();
    const chart = await screen.findByRole('list', { name: 'Time per run, the oldest first' });
    const [older, newer] = within(chart).getAllByRole('img');
    expect(older).toHaveAccessibleName(expect.stringContaining('succeeded, 48.300s; '));
    expect(newer).toHaveAccessibleName(expect.stringContaining('running, '));
    expect(screen.getByText('median 41.500s')).toBeInTheDocument();
    expect(chart.compareDocumentPosition(screen.getByRole('table')) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('shows the medians of the node beside the numbers of each attempt, the one it watches too', async () => {
    vi.stubGlobal('WebSocket', FakeSocket);
    const tasks = [
      mkRun({ run_id: 'r2', task_id: 't2', kind: 'manual', task_status: 'running', attempts: [anAttempt({ task_id: 't2', status: 'running', telemetry: IN_RUNTIME })] }),
      mkRun({ attempts: [anAttempt({ telemetry: EVERY_STAGE_KNOWN })] }),
    ];
    mockFetch.mockImplementation((input: RequestInfo | URL) => jsonResp(String(input).includes('/runs?') ? { tasks, medians: MEDIANS } : {}));
    const { container } = renderPage();
    fireEvent.click(await rowOf('Cron run'));
    const linesOf = (card: Element) => Array.from(card.querySelectorAll('.stage-row'), row => cellsOf(row).slice(0, 3));
    const [watched, inTable] = Array.from(container.querySelectorAll('.stages-card'));
    expect(watched.closest('.live-attempt')).not.toBeNull();
    expect(linesOf(watched)[0]).toEqual(['continuo wait', '90ms', 'median 110ms']);
    expect(linesOf(inTable)[1]).toEqual(['continuo wait', '120ms', 'median 110ms']);
    for (const card of [watched, inTable]) {
      expect(card.querySelector('.stages-card__median')?.textContent).toBe('median 41.500s (last 10 succeeded runs)');
    }
  });

  it('shows the medians of the operation the page shows, and none once that history could not be read', async () => {
    const medians = (value: number) => ({ ...MEDIANS, whole_milliseconds: { value, runs: 10 } });
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = String(input);
      if (!url.includes('/runs?')) return jsonResp({});
      if (url.endsWith('operation=build')) return jsonResp({ error: 'down' }, 503);
      return jsonResp({ tasks: [mkRun({})], medians: medians(url.endsWith('operation=test') ? 2_000 : 9_000) });
    });
    renderPage();
    const median = () => /median [^·]*/.exec(document.querySelector('.section-header__sub')!.textContent!)![0].trim();
    await waitFor(() => expect(median()).toBe('median 9.000s (last 10 succeeded runs)'));
    fireEvent.change(screen.getByLabelText('Operation'), { target: { value: 'test' } });
    await waitFor(() => expect(median()).toBe('median 2.000s (last 10 succeeded runs)'));
    fireEvent.change(screen.getByLabelText('Operation'), { target: { value: 'build' } });
    await waitFor(() => expect(median()).toBe('median —'));
  });

  it('opens a retried task into every attempt, each with its stages, its pod and machine, and what it used', async () => {
    serve(mkRun({ task_status: 'queued', attempt: 1, attempts: [failedAttempt, startingAttempt] }));
    const { container } = renderPage();
    const row = await rowOf('Cron run');
    // The task's own cells add up both attempts, and say the stage it is in now.
    expect(cellsOf(row).slice(3, 9))
      .toEqual(['2', '57.300s so far · 2 attempts · in Kubernetes start', '3.010s', '12.290s', '6.400s', '35.600s']);
    expect(openStateOf(row)).toBe('false');
    expect(container.querySelector('.run-attempts')).toBeNull();

    fireEvent.click(row);
    expect(openStateOf(row)).toBe('true');
    const [first, second] = Array.from(container.querySelectorAll('.attempt-row'));
    expect(cellsOf(first))
      .toEqual(['1', 'failed', '—', '48.300s', '2.920s', '3.380s', '6.400s', '35.600s', 'open log ↗']);
    expect(cellsOf(second))
      .toEqual(['2', 'queued', '—', '9.000s so far · in Kubernetes start', '90ms', '8.910s', '—', '—', '—']);

    fireEvent.click(first);
    expect(Array.from(container.querySelectorAll('.run-attempts .stages-card'), (card) => [
      card.querySelector('.stages-card__what')!.textContent, card.querySelector('.stages-card__where')!.textContent,
    ])).toEqual([
      ['attempt 1 · 48.300s', 'pod orders-t1-x7k2m · machine machine-1 · CPU time 6.412s · memory peak 393.8 MiB of 1 GiB'],
      ['attempt 2 · 9.000s so far', 'pod orders-t1-r1-b9q4z · machine machine-2'],
    ]);

    fireEvent.click(row);
    expect(container.querySelector('.run-attempts')).toBeNull();
  });

  it('says under a run what a memory kill of its task led to, also when the task succeeded', async () => {
    const limit = (memory_limit_bytes: number, over: Partial<AttemptTelemetry> = {}) => ({ ...EVERY_STAGE_KNOWN, memory_limit_bytes, ...over });
    serve(mkRun({ attempt: 1, attempts: [
      anAttempt({ status: 'failed', failure_class: 'resource', failure_reason: 'oom_killed', started_at: '2026-05-10T10:00:05Z', telemetry: limit(2 ** 30) }),
      anAttempt({ attempt: 1, started_at: '2026-05-10T10:01:05Z', telemetry: limit(2 ** 31, { memory_peak_bytes: 1.3 * 2 ** 30 }) }),
    ] }));
    renderPage();
    const row = await rowOf('Cron run');
    expect(row.nextElementSibling!.textContent)
      .toBe('memoryTry 1 was killed at 1 GiB. Try 2 ran with 2 GiB and used 1.3 GiB. Set memory: 2Gi on this node.');

    cleanup();
    serve(mkRun({ task_status: 'failed', attempts: [
      anAttempt({ status: 'failed', failure_class: 'invalid', failure_reason: 'oom_killed_at_maximum', started_at: '2026-05-10T10:00:05Z', telemetry: limit(2 ** 33) }),
    ] }));
    renderPage();
    // The node page is of project svc.
    expect((await rowOf('Cron run')).nextElementSibling!.textContent)
      .toBe('memoryKilled at 8 GiB, the maximum for project svc. An admin can raise it (worker.maxJobSize).');
  });

  it('stays a table row with cells, and opens from a button in its first cell', async () => {
    const user = userEvent.setup();
    serve(mkRun({ created_at: '2026-06-01T00:00:00Z', attempts: [failedAttempt] }));
    const { container } = renderPage();
    const row = await rowOf('Cron run');
    expect(screen.getAllByRole('row')).toContain(row);
    expect(row).not.toHaveAttribute('tabindex');
    const button = within(row.children[0] as HTMLElement).getByRole('button', {
      name: `Attempts in the run created ${new Date('2026-06-01T00:00:00Z').toLocaleString()}`,
    });
    expect(button.getAttribute('aria-expanded')).toBe('false');

    button.focus();
    await user.keyboard('{Enter}');
    expect(button.getAttribute('aria-expanded')).toBe('true');
    expect(container.querySelectorAll('.attempt-row')).toHaveLength(1);

    await user.keyboard(' ');
    expect(container.querySelector('.run-attempts')).toBeNull();
  });

  it("links the date of a run to the run, above the run's schedule, and leaves the attempts closed", async () => {
    const created = '2026-06-01T00:00:00Z';
    serve(mkRun({ run_id: 'run 7', created_at: created, attempts: [failedAttempt] }));
    renderPage();
    const row = await rowOf('Cron run');
    const date = within(row).getByRole('link', { name: new Date(created).toLocaleString() });
    expect(date).toHaveAttribute('href', '/run/run%207');
    expect(date.nextElementSibling).toHaveTextContent('daily');

    // The browser opens a Cmd-click elsewhere, so the page stays, and so do its attempts.
    fireEvent.click(date, { metaKey: true });
    expect(openStateOf(row)).toBe('false');

    fireEvent.click(date);
    expect(await screen.findByText('RUN run 7')).toBeInTheDocument();
  });

  it('shows the output of a running attempt once, also when its task is open', async () => {
    serve(mkRun({ task_status: 'queued', attempt: 1, attempts: [failedAttempt, startingAttempt] }));
    renderPage();
    fireEvent.click(await rowOf('Cron run'));
    expect(screen.getAllByText('Live output')).toHaveLength(1);
  });

  it('draws every bar to the scale of the longest task', async () => {
    serve(
      mkRun({ run_id: 'r1', task_id: 't1', kind: 'cron', attempts: [failedAttempt, { ...failedAttempt, attempt: 1 }] }),
      mkRun({ run_id: 'r2', task_id: 't2', kind: 'manual', attempts: [failedAttempt] }),
    );
    renderPage();
    const widthOf = (row: Element) => row.querySelector<HTMLElement>('.stage-bar')!.style.width;
    expect(widthOf(await rowOf('Cron run'))).toBe('100%');
    expect(widthOf(await rowOf('Manual run'))).toBe('50%');
  });

  it('marks no task as slower than another', async () => {
    const ran = (id: string, kind: string, milliseconds: number) => mkRun({
      run_id: id, task_id: id, kind,
      attempts: [anAttempt({ task_id: id, telemetry: telemetryOf([ended('runtime', milliseconds)], milliseconds) })],
    });
    serve(ran('slow', 'manual', 6_000_000), ran('quick', 'cron', 60_000));
    renderPage();
    const slow = await rowOf('Manual run');
    expect(cellsOf(slow).slice(4, 9))
      .toEqual(['1h 40m 0.000s', '—', '—', '1h 40m 0.000s (no breakdown)', 'no breakdown']);
    expect(marksOf(slow)).toEqual(marksOf(await rowOf('Cron run')));
  });

  it('says that the continuo lease wait is unknown, and which colour is which', async () => {
    serve(mkRun({ attempts: [anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })] }));
    const { container } = renderPage();
    expect(cellsOf(await rowOf('Cron run')).slice(4, 9))
      .toEqual(['46.800s + unknown', '1.420s + unknown', '3.380s', '6.400s', '35.600s']);
    expect(Array.from(container.querySelectorAll('.section-header .system-name'), (name) => name.textContent))
      .toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse', 'unknown']);
  });

  it('shows no time, no legend and nothing to open for a task without attempts', async () => {
    serve(mkRun({ task_status: 'skipped', attempts: [] }));
    const { container } = renderPage();
    const row = await rowOf('Cron run');
    expect(cellsOf(row).slice(3)).toEqual(['1', '—', '—', '—', '—', '—', 'v1', '—']);
    expect(screen.getAllByRole('row')).toContain(row);
    expect(row).not.toHaveAttribute('tabindex');
    expect(within(row).queryByRole('button')).toBeNull();
    expect(container.querySelector('.systems-legend')).toBeNull();
    fireEvent.click(row);
    expect(container.querySelector('.run-attempts')).toBeNull();
  });

  it('opens and closes nothing when an error text or a log is clicked', async () => {
    serve(mkRun({
      task_status: 'failed', error_message: 'relation "raw.orders" does not exist',
      attempts: [{ ...failedAttempt, log_s3_key: 'logs/t1-0.log' }],
    }));
    const { container } = renderPage();
    const row = await rowOf('Cron run');
    fireEvent.click(screen.getByRole('button', { name: 'more' }));
    expect(openStateOf(row)).toBe('false');
    fireEvent.click(screen.getByRole('link', { name: 'logs' }));
    expect(openStateOf(row)).toBe('false');

    fireEvent.click(row);
    fireEvent.click(screen.getByRole('link', { name: 'open log ↗' }));
    expect(openStateOf(row)).toBe('true');
    expect(openStateOf(container.querySelector('.attempt-row')!)).toBe('true');
  });

  it('keeps the task, the cards and the queries a person opened while they look at the data contract', async () => {
    serve(mkRun({ task_status: 'queued', attempt: 1, attempts: [failedAttempt, startingAttempt] }));
    const { container } = renderPage();
    fireEvent.click(await rowOf('Cron run'));
    fireEvent.click(container.querySelector('.attempt-row')!);
    fireEvent.click(screen.getByRole('button', { name: 'Queries of attempt 1' }));
    const cards = () => Array.from(container.querySelectorAll('.run-attempts .stages-card__what'), (what) => what.textContent);
    expect(cards()).toEqual(['attempt 1 · 48.300s', 'attempt 2 · 9.000s so far']);
    expect(await screen.findByRole('table', { name: 'Queries' })).toBeInTheDocument();

    fireEvent.click(screen.getByRole('tab', { name: 'Data contract' }));
    expect(cards()).toEqual([]);
    fireEvent.click(screen.getByRole('tab', { name: /^History/ }));
    expect(cards()).toEqual(['attempt 1 · 48.300s', 'attempt 2 · 9.000s so far']);
    expect(await screen.findByRole('table', { name: 'Queries' })).toBeInTheDocument();
  });

  it('keeps a task open when a poll brings its next attempt', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    serve(mkRun({ task_status: 'running', attempts: [failedAttempt] }));
    const { container } = renderPage();
    fireEvent.click(await rowOf('Cron run'));

    serve(mkRun({ task_status: 'queued', attempt: 1, attempts: [failedAttempt, startingAttempt] }));
    await act(async () => { await vi.advanceTimersByTimeAsync(5000); });

    await waitFor(() => expect(container.querySelectorAll('.attempt-row')).toHaveLength(2));
  });
});

describe('NodeDetailPage — live numbers of an attempt that runs', () => {
  beforeEach(() => {
    FakeSocket.opened = [];
    vi.stubGlobal('WebSocket', FakeSocket);
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  });
  afterEach(() => { vi.useRealTimers(); });

  function serve(...tasks: ReturnType<typeof mkRun>[]) {
    mockFetch.mockImplementation((input: RequestInfo | URL) => jsonResp(String(input).includes('/runs?') ? { tasks } : {}));
  }
  const nextPoll = () => act(async () => { await vi.advanceTimersByTimeAsync(5000); });
  const failed = anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN });
  const running = anAttempt({ attempt: 1, status: 'running', telemetry: IN_RUNTIME });
  const runningTask = mkRun({ task_status: 'running', attempt: 1, attempts: [failed, running] });

  // What the pod tells: the queries that ended so far, and then its numbers.
  const { queries, ...numbers } = LIVE_NUMBERS;
  const told = (over: object = {}, list = queries) => [{ type: 'queries', queries: list }, { type: 'numbers', ...numbers, ...over }];

  // The page, once it watches an attempt: the card above the attempt's live output.
  async function watching(...tasks: ReturnType<typeof mkRun>[]) {
    serve(...tasks);
    const { container } = renderPage();
    await screen.findByText('Live output');
    const live = () => container.querySelector('.live-attempt')!;
    return {
      container,
      stages: () => Array.from(live().querySelectorAll('.stage-row'), row => cellsOf(row).slice(0, 2)),
      uses: () => Array.from(live().querySelectorAll('.stages-card__live > *'), place => place.textContent),
      queries: () => Array.from(live().querySelectorAll('[aria-label="Queries"] tbody tr'), row => cellsOf(row).slice(0, 2)),
      list: () => within(live() as HTMLElement).queryByRole('button', { name: /^Queries of attempt/ }),
    };
  }

  it('shows beside the live output the stage it is in, what it uses, and its queries as they end', async () => {
    const page = await watching(runningTask);
    // Until the pod tells anything, the stages are the ones run-controller tells.
    expect(page.stages().at(-1)).toEqual(['dbt (no breakdown yet)', '12.000s so far']);
    expect(page.uses()).toEqual([]);

    expect(FakeSocket.opened.map(s => s.url)).toEqual([expect.stringContaining('task=t1&attempt=1')]);
    FakeSocket.opened[0].deliver(...told());
    expect(page.stages().slice(-3))
      .toEqual([['dbt start', '3.100s'], ['warehouse time · 1 query', '10.051s so far'], ['dbt work', '849ms']]);
    expect(page.uses()).toEqual([
      'memory now 640.0 MiB', 'memory peak so far 671.0 MiB of 2 GiB', 'CPU so far 2.310s',
      expect.stringMatching(/^read at .*\d:09:10/), 'query 2 (CREATE) running 9.800s',
    ]);
    expect(page.queries()).toEqual([['1', 'SELECT']]);

    FakeSocket.opened[0].deliver(...told(
      {
        stage: 'runtime_work', memory_bytes: 83_886_080, runtime_work_milliseconds: 1_900, waiting: null,
        query_totals: [...numbers.query_totals, { kind: 'CREATE', count: 1, milliseconds: 9_900, rows: 5 }],
      },
      [...queries, aQuery(2, 'CREATE', 9_900, { rows: 5 })],
    ));
    expect(page.stages().slice(-2)).toEqual([['warehouse time · 2 queries', '10.051s'], ['dbt work', '1.900s so far']]);
    expect(page.uses()[0]).toBe('memory now 80.0 MiB');
    expect(page.uses().at(-1)).toBe('');
    expect(page.queries()).toEqual([['2', 'CREATE'], ['1', 'SELECT']]);
  });

  it('lists a query that took less than a millisecond', async () => {
    const page = await watching(runningTask);
    FakeSocket.opened[0].deliver(...told(
      {
        stage: 'runtime_work', warehouse_time_milliseconds: 0, runtime_work_milliseconds: 9_400, waiting: null,
        query_totals: [{ kind: 'SELECT', count: 1, milliseconds: 0.6, rows: 14 }],
      },
      [aQuery(1, 'SELECT', 0.6, { rows: 14 })],
    ));
    expect(page.stages().slice(-2)).toEqual([['warehouse time · 1 query', '0ms'], ['dbt work', '9.400s so far']]);
    expect(page.queries()).toEqual([['1', 'SELECT']]);
  });

  it('tells the same of the attempt in the history beneath', async () => {
    const page = await watching(runningTask);
    FakeSocket.opened[0].deliver(...told());
    const row = screen.getByText('Cron run').closest('tr')!;
    // Both attempts of the task together, of which the second runs.
    expect(cellsOf(row).slice(4, 9))
      .toEqual(['1m 11.300s so far · 2 attempts · in warehouse time', '3.010s', '12.290s', '10.349s', '45.651s']);
    expect(Array.from(page.container.querySelectorAll('.section-header .system-name'), name => name.textContent))
      .toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse']);
    fireEvent.click(row);
    expect(cellsOf(page.container.querySelectorAll('.attempt-row')[1]).slice(3, 8))
      .toEqual(['23.000s so far · in warehouse time', '90ms', '8.910s', '3.949s', '10.051s']);
  });

  it('shows the stage of an attempt whose main container has not started', async () => {
    const page = await watching(mkRun({
      task_status: 'queued', attempt: 1, attempts: [failed, anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START })],
    }));
    expect(page.stages().at(-1)).toEqual(['Kubernetes start', '7.000s so far']);
  });

  it('watches the task that runs while a newer one waits for its turn to write the node', async () => {
    const waiting = mkRun({ run_id: 'r2', task_id: 't2', kind: 'manual', task_status: 'pending', attempts: [] });
    const page = await watching(waiting, runningTask);
    expect(FakeSocket.opened.map(s => s.url)).toEqual([expect.stringContaining('task=t1&attempt=1')]);
    expect(page.stages().at(-1)).toEqual(['dbt (no breakdown yet)', '12.000s so far']);
  });

  it('forgets the numbers of an attempt once the next one runs', async () => {
    const first = mkRun({ task_status: 'running', attempts: [anAttempt({ status: 'running', telemetry: IN_RUNTIME })] });
    const page = await watching(first);
    FakeSocket.opened[0].deliver(...told());
    expect(page.uses()).toContain('memory now 640.0 MiB');

    serve(runningTask);
    await nextPoll();
    await waitFor(() => expect(FakeSocket.opened).toHaveLength(2));
    expect(FakeSocket.opened[1].url).toContain('task=t1&attempt=1');
    expect(page.uses()).toEqual([]);
    expect(page.stages().at(-1)).toEqual(['dbt (no breakdown yet)', '12.000s so far']);
  });

  it('shows what run-controller tells once the attempt has ended', async () => {
    const page = await watching(runningTask);
    FakeSocket.opened[0].deliver(...told(), { type: 'ended', status: 'succeeded' });
    // The last numbers stay until the history tells of the end.
    expect(page.uses()).toContain('memory now 640.0 MiB');

    serve(mkRun({ attempt: 1, attempts: [failed, anAttempt({ attempt: 1, telemetry: EVERY_STAGE_KNOWN })] }));
    await nextPoll();
    await waitFor(() => expect(screen.queryByText('Live output')).toBeNull());
    expect(page.container.querySelector('.stages-card')).toBeNull();
    expect(cellsOf(screen.getByText('Cron run').closest('tr')!)[4]).toBe('1m 36.600s · 2 attempts');
  });

  it('keeps the last numbers when the attempt ends while a person looks at the data contract', async () => {
    const page = await watching(runningTask);
    FakeSocket.opened[0].deliver(...told());
    fireEvent.click(screen.getByRole('tab', { name: 'Data contract' }));
    fireEvent.click(screen.getByRole('tab', { name: /^History/ }));
    // Once an attempt has ended, a socket opened after that tells no numbers.
    FakeSocket.opened[1].deliver({ type: 'ended', status: 'succeeded' });
    expect(page.uses()).toContain('memory now 640.0 MiB');
    expect(page.stages().slice(-2)[0]).toEqual(['warehouse time · 1 query', '10.051s so far']);
  });

  it('keeps the queries closed, and their order, while a person looks at the data contract', async () => {
    const page = await watching(runningTask);
    const twoQueries = [...queries, aQuery(2, 'CREATE', 9_900)];
    FakeSocket.opened[0].deliver(...told({}, twoQueries));
    fireEvent.change(screen.getByLabelText('Order'), { target: { value: 'sent' } });
    expect(page.queries()).toEqual([['1', 'SELECT'], ['2', 'CREATE']]);
    const lookAway = () => {
      fireEvent.click(screen.getByRole('tab', { name: 'Data contract' }));
      expect(screen.queryByText('Live output')).toBeNull();
      fireEvent.click(screen.getByRole('tab', { name: /^History/ }));
    };
    lookAway();
    expect(page.queries()).toEqual([['1', 'SELECT'], ['2', 'CREATE']]);
    fireEvent.click(page.list()!);
    lookAway();
    expect(page.list()).toHaveAttribute('aria-expanded', 'false');
    expect(page.queries()).toEqual([]);
  });

  it('keeps what a person did to the queries of an attempt for that attempt alone', async () => {
    const twoQueries = [...queries, aQuery(2, 'CREATE', 9_900)];
    const slowestFirst = [['2', 'CREATE'], ['1', 'SELECT']];
    const attempts = [anAttempt({ status: 'running', telemetry: IN_RUNTIME })];
    const runTask = mkRun({ task_status: 'running', attempts });
    const testTask = mkRun({ run_id: 'r2', task_id: 't2', task_status: 'running', attempts });

    const page = await watching(runTask);
    FakeSocket.opened[0].deliver(...told({}, twoQueries));
    const watch = async (next: ReturnType<typeof mkRun>, bring: () => unknown) => {
      const opened = FakeSocket.opened.length;
      serve(next);
      await act(async () => { await bring(); });
      expect(FakeSocket.opened).toHaveLength(opened + 1);
      FakeSocket.opened[opened].deliver(...told({}, twoQueries));
    };
    const choose = (label: string, value: string) => fireEvent.change(screen.getByLabelText(label), { target: { value } });

    choose('Order', 'sent');
    fireEvent.click(page.list()!);
    expect(page.queries()).toEqual([]);

    await watch(testTask, () => choose('Operation', 'test'));
    expect(page.queries()).toEqual(slowestFirst);
    fireEvent.click(page.list()!);

    await watch(runTask, () => choose('Operation', 'run'));
    expect(page.queries()).toEqual([]);
    fireEvent.click(page.list()!);
    expect(page.queries()).toEqual([['1', 'SELECT'], ['2', 'CREATE']]);
    fireEvent.click(page.list()!);

    // The next attempt of the same task.
    await watch(runningTask, nextPoll);
    expect(page.queries()).toEqual(slowestFirst);
  });
});

describe('NodeDetailPage — history of a run still in flight', () => {
  afterEach(() => { vi.useRealTimers(); });

  // Answers every read with the history `rows` holds at that moment, and
  // counts the history reads.
  type ServedHistory = { current: ReturnType<typeof mkRun>[]; fail?: boolean; httpStatus?: number };
  function serveHistory(rows: ServedHistory) {
    let reads = 0;
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      if (String(input).includes('/runs?')) {
        reads += 1;
        if (rows.fail) return Promise.reject(new Error('no answer'));
        if (rows.httpStatus) return jsonResp({ error: 'run-controller unavailable' }, rows.httpStatus);
        return jsonResp({ tasks: rows.current });
      }
      return jsonResp({});
    });
    return () => reads;
  }
  const nextPoll = () => act(async () => { await vi.advanceTimersByTimeAsync(5000); });

  it('shows the status a queued row ends with, without a reload', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows = { current: [mkRun({ task_status: 'queued' })] };
    serveHistory(rows);
    renderPage();
    expect(await screen.findByTitle('waiting for Job capacity')).toHaveTextContent('queued');

    rows.current = [mkRun({ task_status: 'succeeded' })];
    await nextPoll();

    await waitFor(() => expect(screen.queryByTitle('waiting for Job capacity')).toBeNull());
    expect(screen.getByText('succeeded')).toBeInTheDocument();
  });

  it('stops reading once every row has ended', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows = { current: [mkRun({ task_status: 'running' })] };
    const reads = serveHistory(rows);
    renderPage();
    await screen.findByText('running');

    rows.current = [mkRun({ task_status: 'succeeded' })];
    await nextPoll();
    await screen.findByText('succeeded');
    const readsOnceEnded = reads();

    await nextPoll();
    await nextPoll();

    expect(reads()).toBe(readsOnceEnded);
  });

  it('keeps the rows it holds when a poll fails', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows: ServedHistory = { current: [mkRun({ task_status: 'running' })] };
    serveHistory(rows);
    renderPage();
    await screen.findByText('running');

    rows.fail = true;
    await nextPoll();

    expect(screen.getByText('running')).toBeInTheDocument();
  });

  it('keeps running rows after an HTTP error and recovers on the next poll', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows: { current: ReturnType<typeof mkRun>[]; httpStatus?: number } = {
      current: [mkRun({ task_status: 'running' })],
    };
    const reads = serveHistory(rows);
    renderPage();
    await screen.findByText('running');

    rows.httpStatus = 503;
    await nextPoll();

    expect(screen.getByText('running')).toBeInTheDocument();
    expect(reads()).toBe(2);

    rows.httpStatus = undefined;
    rows.current = [mkRun({ task_status: 'succeeded' })];
    await nextPoll();

    expect(reads()).toBe(3);
    expect(screen.getByText('succeeded')).toBeInTheDocument();
    expect(screen.queryByText('running')).toBeNull();
  });

  it('keeps the rows it holds, and reads on, when the read after a started run fails', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows: ServedHistory = { current: [mkRun({ task_status: 'running' })] };
    const reads = serveHistory(rows);
    renderPage();
    await screen.findByText('running');

    rows.fail = true;
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await waitFor(() => expect(reads()).toBe(2));
    await flush();
    expect(screen.getByText('running')).toBeInTheDocument();

    rows.fail = false;
    rows.current = [mkRun({ task_status: 'succeeded' })];
    await nextPoll();
    expect(await screen.findByText('succeeded')).toBeInTheDocument();
  });

  it('shows no rows of another operation when the history of the chosen one cannot be read, and reads it again', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows: ServedHistory = { current: [mkRun({})] };
    const reads = serveHistory(rows);
    renderPage();
    await screen.findByText('succeeded');

    rows.fail = true;
    fireEvent.change(screen.getByLabelText('Operation'), { target: { value: 'test' } });
    expect(await screen.findByText('No runs yet on this node.')).toBeInTheDocument();

    rows.fail = false;
    await nextPoll();
    expect(screen.getByText('succeeded')).toBeInTheDocument();
    expect(reads()).toBe(3);
    await nextPoll();
    expect(reads()).toBe(3);
  });

  it('shows a run started from the page when the read after its start fails', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const rows: ServedHistory = { current: [mkRun({})] };
    const reads = serveHistory(rows);
    renderPage();
    await screen.findByText('succeeded');

    rows.fail = true;
    fireEvent.click(screen.getByRole('button', { name: /run this node/i }));
    await waitFor(() => expect(reads()).toBe(2));
    await flush();

    rows.fail = false;
    rows.current = [mkRun({ run_id: 'r2', task_id: 't2', task_status: 'running' }), mkRun({})];
    await nextPoll();
    expect(screen.getByText('running')).toBeInTheDocument();
  });

  it('waits for a slow first answer, however long it takes', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
    const answers: ReturnType<typeof deferred>[] = [];
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      if (!String(input).includes('/runs?')) return jsonResp({});
      answers.push(deferred());
      return answers.at(-1)!.promise;
    });
    renderPage();
    for (let i = 0; i < 4; i++) await nextPoll();
    expect(answers).toHaveLength(1);
    answers[0].resolve(await jsonResp({ tasks: [mkRun({})] }));
    expect(await screen.findByText('succeeded')).toBeInTheDocument();
  });

  it.each([
    ['the read of another one failed', () => Promise.reject(new Error('no answer'))],
    ['another one has a running run', () => jsonResp({ tasks: [mkRun({ task_status: 'running' })] })],
  ])('waits for a slow first answer of an operation, also when %s', async (_, answerOfTheOther) => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
    const answers: ReturnType<typeof deferred>[] = [];
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      if (!String(input).includes('/runs?')) return jsonResp({});
      if (String(input).includes('operation=run')) return answerOfTheOther();
      answers.push(deferred());
      return answers.at(-1)!.promise;
    });
    renderPage();
    await flush();
    fireEvent.change(screen.getByLabelText('Operation'), { target: { value: 'test' } });
    for (let i = 0; i < 4; i++) await nextPoll();
    expect(answers).toHaveLength(1);
    answers[0].resolve(await jsonResp({ tasks: [mkRun({})] }));
    expect(await screen.findByText('succeeded')).toBeInTheDocument();
  });

  // The live output comes over a socket and is told at once. The history is read.
  describe('while the live output is ahead of it', () => {
    beforeEach(() => {
      FakeSocket.opened = [];
      vi.stubGlobal('WebSocket', FakeSocket);
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
    });

    const seconds = (n: number) => act(async () => { await vi.advanceTimersByTimeAsync(n * 1000); });
    const running = (telemetry: AttemptTelemetry) =>
      mkRun({ task_status: 'running', attempts: [anAttempt({ status: 'running', telemetry })] });
    const IN_CONTINUO_WAIT = telemetryOf([current('continuo_wait', 64)], 64);
    const { queries: _, ...noBreakdown } = LIVE_NO_BREAKDOWN;
    const told = { type: 'numbers', ...noBreakdown };

    // The page, once it watches an attempt of which the history says what rows holds.
    async function watching(rows: { current: ReturnType<typeof mkRun>[] }) {
      const reads = serveHistory(rows);
      const { container } = renderPage();
      await screen.findByText('Live output');
      const stage = () => container.querySelector('.live-attempt .stage-row--current .stage-row__name')?.textContent;
      return { reads, stage, socket: FakeSocket.opened[0] };
    }

    it('reads it at once when the pod tells its first numbers, and shows the runtime', async () => {
      const rows = { current: [running(IN_CONTINUO_WAIT)] };
      const { reads, stage, socket } = await watching(rows);
      expect(stage()).toBe('continuo wait');
      expect(reads()).toBe(1);

      rows.current = [running(IN_RUNTIME)];
      socket.deliver(told);
      await seconds(0);
      expect(reads()).toBe(2);
      expect(stage()).toBe('dbt (no breakdown yet)');
    });

    it('reads it at once when it does not hold the attempt yet', async () => {
      const rows = { current: [mkRun({ task_status: 'pending', attempts: [] })] };
      const { reads, stage, socket } = await watching(rows);
      rows.current = [running(IN_RUNTIME)];
      socket.deliver(told);
      await seconds(0);
      expect(reads()).toBe(2);
      expect(stage()).toBe('dbt (no breakdown yet)');
    });

    it('reads it again every second until it has caught up, and then every 5 seconds', async () => {
      const rows = { current: [running(IN_CONTINUO_WAIT)] };
      const { reads, stage, socket } = await watching(rows);
      socket.deliver(told);
      await seconds(0);
      expect(reads()).toBe(2);
      expect(stage()).toBe('continuo wait');

      rows.current = [running(IN_RUNTIME)];
      await seconds(1);
      expect(reads()).toBe(3);
      expect(stage()).toBe('dbt (no breakdown yet)');

      socket.deliver(told);
      await seconds(4);
      expect(reads()).toBe(3);
      await seconds(1);
      expect(reads()).toBe(4);
      await seconds(10);
      expect(reads()).toBe(6);
    });

    it('reads it at once when the pod tells that the runtime exited', async () => {
      const rows = { current: [running(IN_RUNTIME)] };
      const { reads, stage, socket } = await watching(rows);
      socket.deliver(told);
      await seconds(0);
      expect(reads()).toBe(1);

      rows.current = [running(IN_CONTINUO_END)];
      socket.deliver({ ...told, stage: 'continuo_end' });
      await seconds(0);
      expect(reads()).toBe(2);
      expect(stage()).toBe('continuo end');
    });

    it('reads it at once when the attempt has ended, and the card goes away', async () => {
      const rows = { current: [running(IN_RUNTIME)] };
      const { reads, stage, socket } = await watching(rows);
      expect(stage()).toBe('dbt (no breakdown yet)');

      rows.current = [mkRun({ attempts: [anAttempt({ telemetry: EVERY_STAGE_KNOWN })] })];
      socket.deliver({ type: 'ended', status: 'succeeded' });
      await seconds(0);
      expect(reads()).toBe(2);
      expect(screen.queryByText('Live output')).toBeNull();
      expect(screen.getByText('succeeded')).toBeInTheDocument();
    });

    it('reads it every 5 seconds again when it has not caught up after 10 seconds, until the pod tells more', async () => {
      const rows = { current: [running(IN_CONTINUO_WAIT)] };
      const { reads, stage, socket } = await watching(rows);
      socket.deliver(told);
      await seconds(10);
      const readsInTime = reads();
      expect(readsInTime).toBe(12);
      await seconds(4);
      socket.deliver(told);
      expect(reads()).toBe(readsInTime);
      await seconds(6);
      expect(reads()).toBe(readsInTime + 2);

      socket.deliver({ ...told, stage: 'continuo_end' });
      await seconds(0);
      expect(reads()).toBe(readsInTime + 3);
      rows.current = [running(IN_CONTINUO_END)];
      await seconds(1);
      expect(reads()).toBe(readsInTime + 4);
      expect(stage()).toBe('continuo end');
    });

    it('starts no read before the one under way has its answer, and shows a slow answer', async () => {
      const rows = { current: [running(IN_CONTINUO_WAIT)] };
      const { stage, socket } = await watching(rows);
      const answers: ReturnType<typeof deferred>[] = [];
      mockFetch.mockImplementation(() => {
        answers.push(deferred());
        return answers.at(-1)!.promise;
      });

      socket.deliver(told);
      await seconds(3);
      expect(answers).toHaveLength(1);

      answers[0].resolve(await jsonResp({ tasks: [running(IN_RUNTIME)] }));
      await seconds(0);
      expect(stage()).toBe('dbt (no breakdown yet)');
    });

    it('gives a read up that has had no answer for 10 seconds, and reads again', async () => {
      const rows = { current: [running(IN_CONTINUO_WAIT)] };
      const { stage, socket } = await watching(rows);
      const signals: AbortSignal[] = [];
      mockFetch.mockImplementation((_: RequestInfo | URL, { signal }: RequestInit) => {
        signals.push(signal!);
        return signals.length === 1 ? new Promise(() => {}) : jsonResp({ tasks: [running(IN_RUNTIME)] });
      });

      socket.deliver(told);
      await seconds(9);
      expect(signals.map(s => s.aborted)).toEqual([false]);
      await seconds(1);
      expect(signals.map(s => s.aborted)).toEqual([true, false]);
      expect(stage()).toBe('dbt (no breakdown yet)');
    });
  });
});

// A seed's history read: the outage of its views and, on a task whose load
// stopped, the objects it named.
function seedHistory(
  tasks: unknown[],
  outage: unknown = null,
  options: { post?: (init: RequestInit) => Promise<Response> } = {},
) {
  return (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.toString();
    if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-seed', test_count: 1, test_count_known: true });
    if (url.endsWith('/run') && init?.method === 'POST') {
      return options.post ? options.post(init) : jsonResp({ run_id: 'fr', schedule_name: 'single-node-run-00ff00ff' });
    }
    if (url.includes('/run-preview?')) return jsonResp({ error: 'unavailable' }, 500);
    return jsonResp({ tasks, outage });
  };
}

const runPosts = () => (mockFetch.mock.calls as unknown as [string, RequestInit?][])
  .filter(c => String(c[0]).endsWith('/run') && c[1]?.method === 'POST')
  .map(c => c[1] as RequestInit);

async function openFullRefreshDialog() {
  await waitFor(() => screen.getByRole('option', { name: /full refresh/i }));
  await userEvent.selectOptions(screen.getByLabelText(/operation/i), 'full_refresh');
  await userEvent.click(screen.getByRole('button', { name: 'Full refresh this node' }));
  return screen.findByRole('dialog');
}

describe('NodeDetailPage — outage of a view after a seed load', () => {
  const since = '2026-11-24T09:16:02Z';
  const outageOf = (state: string, over: Record<string, unknown> = {}) =>
    ({ state, since, seed_node_id: 'analytics.seed_fx_rates_eur', run_id: 'r1', ...over });

  it('shows the view missing in production since its seed load', async () => {
    mockFetch.mockImplementation(seedHistory([], outageOf('missing')));
    const { container } = renderPage();
    const strip = (await screen.findByText(/Missing in production since/)).closest('.info-strip')!;
    expect(strip).toHaveClass('info-strip--error');
    expect(strip).toHaveTextContent(`since ${new Date(since).toLocaleString()}`);
    expect(screen.getByText(/analytics.seed_fx_rates_eur/)).toBeInTheDocument();
    expect(container.querySelectorAll('.info-strip--warning')).toHaveLength(0);
  });

  it('shows a stale view as a warning', async () => {
    mockFetch.mockImplementation(seedHistory([], outageOf('stale')));
    renderPage();
    const strip = (await screen.findByText(/Stale since/)).closest('.info-strip')!;
    expect(strip).toHaveClass('info-strip--warning');
    expect(strip).toHaveTextContent('after analytics.seed_fx_rates_eur was created again');
  });

  it('names the outage without a time when the server gives none', async () => {
    mockFetch.mockImplementation(seedHistory([], outageOf('missing', { since: null })));
    renderPage();
    const strip = (await screen.findByText(/Missing in production/)).closest('.info-strip')!;
    expect(strip).not.toHaveTextContent('since');
  });

  it('shows no strip for a node without an outage', async () => {
    mockFetch.mockImplementation(seedHistory([mkRun({})], null));
    const { container } = renderPage();
    await screen.findByRole('table');
    expect(screen.queryByText(/Missing in production|Stale since/)).toBeNull();
    expect(container.querySelectorAll('.info-strip--error')).toHaveLength(0);
  });

  it('drops the strip once a later read reports no outage', async () => {
    let outage: unknown = outageOf('missing');
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) =>
      seedHistory([], outage)(input, init));
    renderPage();
    await screen.findByText(/Missing in production since/);
    outage = null;
    fireEvent.change(screen.getByLabelText(/operation/i), { target: { value: 'test' } });
    fireEvent.change(screen.getByLabelText(/operation/i), { target: { value: 'run' } });
    await waitFor(() => expect(screen.queryByText(/Missing in production since/)).toBeNull());
  });
});

describe('NodeDetailPage — objects a seed full refresh may drop', () => {
  const stopped = (objects: string[]) => mkRun({ kind: 'single_node_run', task_status: 'failed', failure_class: 'task', failure_reason: 'unowned_dependents', blocking_objects: objects } as never);

  it('lets the operator name the objects a seed full refresh may drop', async () => {
    mockFetch.mockImplementation(seedHistory([stopped(['e2e_bi.seed_reader'])]));
    renderPage();
    const dialog = await openFullRefreshDialog();
    expect(dialog).toHaveTextContent(/views that read it are rebuilt in the same run/i);
    const box = screen.getByRole('checkbox', { name: 'e2e_bi.seed_reader' });
    expect(box).not.toBeChecked();
    await userEvent.click(box);
    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(1));
    expect(bodyOf(runPosts()[0])).toEqual({
      request_id: expect.stringMatching(UUID),
      operation: 'full_refresh',
      acknowledged_dependents: ['e2e_bi.seed_reader'],
    });
  });

  it('sends only the ticked objects, in the order the dialog lists them', async () => {
    mockFetch.mockImplementation(seedHistory([stopped(['bi.a', 'bi.b', 'bi.c', 'bi.a'])]));
    renderPage();
    await openFullRefreshDialog();
    expect(screen.getAllByRole('checkbox')).toHaveLength(3);
    await userEvent.click(screen.getByRole('checkbox', { name: 'bi.c' }));
    await userEvent.click(screen.getByRole('checkbox', { name: 'bi.a' }));
    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(1));
    expect(bodyOf(runPosts()[0]).acknowledged_dependents).toEqual(['bi.a', 'bi.c']);
  });

  it('sends no acknowledged_dependents when none is ticked', async () => {
    mockFetch.mockImplementation(seedHistory([stopped(['bi.a'])]));
    renderPage();
    await openFullRefreshDialog();
    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(1));
    expect(bodyOf(runPosts()[0])).not.toHaveProperty('acknowledged_dependents');
  });

  it('lists no object when the newest task named none', async () => {
    mockFetch.mockImplementation(seedHistory([mkRun({ kind: 'single_node_run' }), stopped(['bi.a'])]));
    renderPage();
    const dialog = await openFullRefreshDialog();
    expect(screen.queryByRole('checkbox')).toBeNull();
    expect(dialog).not.toHaveClass('dialog--wide');
  });

  it('does not offer the objects on the dialog of a node that is not a seed', async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.endsWith('/meta')) return jsonResp({ node_type: 'dbt-model', test_count: 1, test_count_known: true });
      return seedHistory([mkRun({})])(input, init);
    });
    renderPage();
    const dialog = await openFullRefreshDialog();
    expect(dialog).toHaveTextContent(/Only this node runs/);
    expect(dialog).not.toHaveTextContent(/views that read it are rebuilt/);
  });

  it('a retry that names the same objects sends the same request id, other objects a new one', async () => {
    let n = 0;
    mockFetch.mockImplementation(seedHistory([stopped(['bi.a', 'bi.b'])], null, {
      post: () => (n++ < 2 ? Promise.reject(new Error('timeout')) : jsonResp({ run_id: 'fr', schedule_name: 's' })),
    }));
    renderPage();

    await openFullRefreshDialog();
    await userEvent.click(screen.getByRole('checkbox', { name: 'bi.b' }));
    await userEvent.click(screen.getByRole('checkbox', { name: 'bi.a' }));
    await confirmFullRefresh();
    await screen.findByText('Request failed — please try again');

    await userEvent.click(screen.getByRole('button', { name: 'Full refresh this node' }));
    await userEvent.click(await screen.findByRole('checkbox', { name: 'bi.a' }));
    await userEvent.click(screen.getByRole('checkbox', { name: 'bi.b' }));
    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(2));
    expect(bodyOf(runPosts()[1]).request_id).toBe(bodyOf(runPosts()[0]).request_id);
    expect(bodyOf(runPosts()[1]).acknowledged_dependents).toEqual(['bi.a', 'bi.b']);
    await screen.findByText('Request failed — please try again');

    await userEvent.click(screen.getByRole('button', { name: 'Full refresh this node' }));
    await userEvent.click(await screen.findByRole('checkbox', { name: 'bi.a' }));
    await confirmFullRefresh();
    await waitFor(() => expect(runPosts()).toHaveLength(3));
    expect(bodyOf(runPosts()[2]).request_id).not.toBe(bodyOf(runPosts()[0]).request_id);
    expect(bodyOf(runPosts()[2]).acknowledged_dependents).toEqual(['bi.a']);
  });
});

describe('NodeDetailPage — metadata of the node the page has left', () => {
  it.each(['success', 'failure'] as const)('ignores a late metadata %s after another node answers', async (outcome) => {
    const old = deferred();
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/nodes/svc/schema/tbl/meta') return old.promise;
      if (url === '/api/nodes/svc/schema/other/meta') {
        return jsonResp({ node_type: 'dbt-model', test_count: 3, test_count_known: true });
      }
      return jsonResp({ tasks: [], nodes: [] });
    });
    renderWithLinksTo('svc.schema.other');
    await waitFor(() => expect(mockFetch).toHaveBeenCalledWith('/api/nodes/svc/schema/tbl/meta'));

    fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.other' }));
    await screen.findByText('dbt-model');

    if (outcome === 'success') {
      old.resolve(await jsonResp({ node_type: 'python-csv', source_uri: 's3://fixture/old-node.csv', inactive: true }));
    } else {
      old.reject(new Error('old metadata unavailable'));
    }
    await flush();

    expect(screen.getByText('dbt-model')).toBeInTheDocument();
    expect(screen.queryByText('python-csv')).toBeNull();
    expect(screen.queryByText(/old-node.csv/)).toBeNull();
    fireEvent.change(screen.getByLabelText(/operation/i), { target: { value: 'test' } });
    expect(screen.getByRole('button', { name: /test this node/i })).not.toBeDisabled();
  });

  it('clears metadata while the next node is still answering', async () => {
    const next = deferred();
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/nodes/svc/schema/tbl/meta') {
        return jsonResp({ node_type: 'python-csv', source_uri: 's3://fixture/old-node.csv' });
      }
      if (url === '/api/nodes/svc/schema/other/meta') return next.promise;
      return jsonResp({ tasks: [], nodes: [] });
    });
    renderWithLinksTo('svc.schema.other');
    await screen.findByText('python-csv');

    fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.other' }));

    expect(screen.queryByText('python-csv')).toBeNull();
    expect(screen.queryByText(/old-node.csv/)).toBeNull();
    next.resolve(await jsonResp({ node_type: 'dbt-model' }));
    await screen.findByText('dbt-model');
  });

  it('ignores metadata after navigating to a name with no table', async () => {
    const old = deferred();
    mockFetch.mockImplementation((input: RequestInfo | URL) =>
      String(input).endsWith('/meta') ? old.promise : jsonResp({ tasks: [], nodes: [] }));
    renderWithLinksTo('svc.schema');
    await waitFor(() => expect(mockFetch).toHaveBeenCalledWith('/api/nodes/svc/schema/tbl/meta'));

    fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema' }));
    old.resolve(await jsonResp({ node_type: 'python-csv', source_uri: 's3://fixture/old-node.csv' }));
    await flush();

    expect(screen.queryByText('python-csv')).toBeNull();
    expect(screen.queryByText(/old-node.csv/)).toBeNull();
  });
});

describe('NodeDetailPage — dialogs of the node the page has left', () => {
  it('closes the full refresh confirmation when the page moves to another node, and posts nothing', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model'));
    renderWithLinksTo('svc.schema.other');
    const dialog = await openFullRefreshDialog();
    expect(dialog).toHaveTextContent('Full refresh svc.schema.tbl?');

    fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.other' }));

    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    expect(runPosts()).toHaveLength(0);
  });

  it('closes the older release picker when the page moves to another node', async () => {
    mockFetch.mockImplementation(metaAndRuns('dbt-model'));
    renderWithLinksTo('svc.schema.other');
    fireEvent.click(await screen.findByRole('button', { name: /run on an older release/i }));
    await screen.findByRole('dialog');

    fireEvent.click(screen.getByRole('button', { name: 'go to svc.schema.other' }));

    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  });
});

describe('NodeDetailPage — tabs', () => {
  const contractV1 = {
    unique_id: 'schema.tbl', version: 1, contract_hash: 'sha256:a', release_id: 'rel-1',
    promoted_at: '2026-11-13T09:02:44Z', content_hash: 'sha256:c', is_current: true,
    same_as_version: null, continuo_contracts: '0.2.0', ontology_version: '',
    document_yaml: 'id: schema.tbl\n',
  };

  // Answers the contract with one version and every other read with an empty history.
  function serveWithDataContract() {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === '/api/nodes/svc/schema/tbl/data-contract') {
        return jsonResp({ contract: contractV1, versions: [{ ...contractV1, document_yaml: undefined }] });
      }
      return jsonResp({ tasks: [] });
    });
  }

  const contractReads = () =>
    mockFetch.mock.calls.filter(c => String(c[0]).startsWith('/api/nodes/svc/schema/tbl/data-contract'));

  function renderAt(search: string) {
    return render(
      <MemoryRouter initialEntries={[`/node/svc.schema.tbl${search}`]}>
        <Routes>
          <Route path="/node/:fqn" element={<NodeDetailPage />} />
        </Routes>
      </MemoryRouter>,
    );
  }

  it('shows the History and Data contract tabs, History first and selected', async () => {
    serveWithDataContract();
    renderAt('');

    const tabs = await screen.findAllByRole('tab');
    expect(tabs.map(t => t.textContent)).toEqual(['History0', 'Data contract']);
    expect(screen.getByRole('tab', { name: /^History/ })).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByRole('tab', { name: 'Data contract' })).toHaveAttribute('aria-selected', 'false');
  });

  it('puts the tabs directly under the page header', async () => {
    serveWithDataContract();
    const { container } = renderAt('');

    await screen.findAllByRole('tab');
    expect(container.querySelector('.page-header')?.nextElementSibling).toBe(screen.getByRole('tablist'));
  });

  it('shows the node history and reads no contract while History is selected', async () => {
    serveWithDataContract();
    renderAt('');

    expect(await screen.findByText('Node history')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Current data contract' })).not.toBeInTheDocument();
    expect(contractReads()).toHaveLength(0);
  });

  it('shows the data contract and hides the node history when Data contract is selected', async () => {
    serveWithDataContract();
    const user = userEvent.setup();
    renderAt('');

    await user.click(await screen.findByRole('tab', { name: 'Data contract' }));

    expect(await screen.findByRole('region', { name: 'Current data contract' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Data contract' })).toHaveAttribute('aria-selected', 'true');
    expect(screen.queryByText('Node history')).not.toBeInTheDocument();
    expect(contractReads()).toHaveLength(1);
  });

  it('opens on the Data contract tab for ?tab=data-contract', async () => {
    serveWithDataContract();
    renderAt('?tab=data-contract');

    expect(await screen.findByRole('region', { name: 'Current data contract' })).toBeInTheDocument();
    expect(screen.queryByText('Node history')).not.toBeInTheDocument();
  });

  it('falls back to History for an unknown tab', async () => {
    serveWithDataContract();
    renderAt('?tab=nope');

    expect(await screen.findByText('Node history')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /^History/ })).toHaveAttribute('aria-selected', 'true');
  });

  it('keeps the explanation of the chosen operation on the Data contract tab, without the sentence about the history below', async () => {
    serveWithDataContract();
    renderAt('?tab=data-contract');

    fireEvent.change(await screen.findByLabelText('Operation'), { target: { value: 'build' } });
    expect(await screen.findByText(/Build runs/)).toBeInTheDocument();
    expect(screen.queryByText(/These stats combine/)).not.toBeInTheDocument();
  });

  it('keeps the sentence about the history on the History tab', async () => {
    serveWithDataContract();
    renderAt('');

    fireEvent.change(await screen.findByLabelText('Operation'), { target: { value: 'build' } });
    expect(await screen.findByText(/These stats combine model \+ tests/)).toBeInTheDocument();
  });

  it('keeps the back link to the schedule the page was opened from when a tab is clicked', async () => {
    serveWithDataContract();
    const user = userEvent.setup();
    renderPage({ type: 'schedule', name: 'daily', mode: 'latest' });

    expect(await screen.findByRole('button', { name: /back to daily/i })).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: 'Data contract' }));
    await screen.findByRole('region', { name: 'Current data contract' });
    await user.click(screen.getByRole('tab', { name: /^History/ }));
    await screen.findByText('Node history');

    await user.click(screen.getByRole('button', { name: /back to daily/i }));
    expect(await screen.findByText('LATEST MODE')).toBeInTheDocument();
  });

  it('counts the runs on the History tab and gives the Data contract tab no count', async () => {
    mockFetch.mockImplementation(() => jsonResp({ tasks: [mkRun({ task_id: 't1' }), mkRun({ task_id: 't2', run_id: 'r2' })] }));
    renderAt('');

    await screen.findByText('Node history');
    // The heading renders before the history read lands, so the count is awaited.
    await waitFor(() => expect(screen.getByRole('tab', { name: /History/ })).toHaveTextContent('History2'));
    expect(screen.getByRole('tab', { name: 'Data contract' })).toHaveTextContent(/^Data contract$/);
  });

  it('keeps the run controls on the Data contract tab', async () => {
    serveWithDataContract();
    renderAt('?tab=data-contract');

    expect(await screen.findByRole('button', { name: /run this node/i })).toBeInTheDocument();
  });
});
