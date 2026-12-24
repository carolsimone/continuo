// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach } from 'vitest';
import { render, screen, fireEvent, act } from '@testing-library/react';
import { MemoryRouter, Routes, Route } from 'react-router';
import WorkersPage from '../../src/client/WorkersPage';
import type { WorkerDTO } from '../../src/client/types';

vi.mock('../../src/client/auth/UserMenu', () => ({ default: () => null }));

const CONNECTED: WorkerDTO = {
  tenant_id: 'acme', worker_id: 'analytics', connected: true,
  connected_since: '2026-12-06T09:00:00Z', disconnected_since: null,
  from_address: '10.0.0.7:41234', version: '0.27.0', clock_offset_seconds: 2.14,
  held_by_instance: 'execution-controller-0', ready: true, failed_check: '',
  takeovers: 0, renewed_at: '2026-12-06T10:00:00Z', checks: [],
};
const DISCONNECTED: WorkerDTO = {
  ...CONNECTED, worker_id: 'finance', connected: false,
  disconnected_since: '2026-12-06T09:30:00Z', from_address: '10.0.0.9:5000', version: '',
  clock_offset_seconds: null, held_by_instance: '',
};
const LAPSED: WorkerDTO = {
  ...CONNECTED, worker_id: 'marketing', connected: false, disconnected_since: null,
  clock_offset_seconds: -12.3, held_by_instance: '', takeovers: 1,
};

function answer(body: unknown, ok = true, status = 200) {
  return Promise.resolve({ ok, status, json: () => Promise.resolve(body) });
}

function renderPage() {
  return render(
    <MemoryRouter initialEntries={['/workers']}>
      <Routes>
        <Route path="/" element={<div>HOME</div>} />
        <Route path="/workers" element={<WorkersPage />} />
      </Routes>
    </MemoryRouter>,
  );
}

afterEach(() => { vi.unstubAllGlobals(); vi.restoreAllMocks(); vi.useRealTimers(); });

describe('WorkersPage', () => {
  it('shows a connected worker: pill, since, address, version, offset and instance', async () => {
    const fetchMock = vi.fn(() => answer({ workers: [CONNECTED], read_at: '2026-12-06T10:00:05Z' }));
    vi.stubGlobal('fetch', fetchMock);
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalledWith('/api/workers', expect.anything());
    const card = container.querySelector('.worker-card')!;
    expect(card.textContent).toContain('acme');
    expect(card.querySelector('.pill-sm--succeeded')?.textContent).toBe('Connected');
    expect(card.textContent).toContain(`Connected since ${new Date(CONNECTED.connected_since!).toLocaleString()}`);
    expect(card.textContent).toContain('from 10.0.0.7:41234');
    expect(card.textContent).toContain('0.27.0');
    expect(card.textContent).toContain('2.1 s ahead of continuo');
    expect(card.textContent).toContain('execution-controller-0');
    expect(card.classList.contains('worker-card--offline')).toBe(false);
    expect(card.querySelector('.info-strip--warning')).toBeNull();
    expect(container.querySelector('.section-header__count')?.textContent).toBe('1');
  });

  it('shows a disconnected worker with when it closed, its last address and the unknowns', async () => {
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [DISCONNECTED] })));
    const { container } = renderPage();
    expect(await screen.findByText('finance')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    expect(card.querySelector('.pill-sm--failed')?.textContent).toBe('Disconnected');
    expect(card.classList.contains('worker-card--offline')).toBe(true);
    expect(card.textContent).toContain(`Disconnected since ${new Date(DISCONNECTED.disconnected_since!).toLocaleString()}`);
    expect(card.textContent).toContain('last from 10.0.0.9:5000');
    expect(card.textContent).toContain('not a release build');
    expect(card.textContent).toContain('not reported yet');
  });

  it('shows a lapsed lease, a clock too far off and a takeover as warnings', async () => {
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [LAPSED] })));
    const { container } = renderPage();
    expect(await screen.findByText('marketing')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    const facts = Array.from(card.querySelectorAll('.preview-facts > span:not(.preview-facts__sep)')).map((e) => e.textContent);
    expect(facts).toEqual(expect.arrayContaining(['No working connection', `lease last renewed ${new Date(LAPSED.renewed_at!).toLocaleString()}`]));
    const warnings = Array.from(card.querySelectorAll('.info-strip--warning')).map((e) => e.textContent);
    expect(warnings.some((t) => t?.includes('12.3 s behind continuo') && t.includes('more than 10 s off'))).toBe(true);
    expect(warnings).toContainEqual(expect.stringContaining("Taken over 1 time: two processes held the worker's key"));
  });

  it('shows each check with its state, its last run and its problem, and why the worker takes no work', async () => {
    const notReady: WorkerDTO = {
      ...CONNECTED, ready: false, failed_check: 'warehouse',
      checks: [
        { check: 'kubernetes_permissions', passed: true, problem: '', checked_at: '2026-12-06T09:59:00Z', running: false, off: false },
        { check: 'images', passed: false, problem: 'not checked yet', checked_at: null, running: true, off: false },
        { check: 'warehouse', passed: false, problem: 'the login of sales (warehouse) cannot reach the warehouse: password authentication failed', checked_at: '2026-12-06T09:59:30Z', running: false, off: false },
        { check: 'policy_file', passed: true, problem: '', checked_at: null, running: false, off: false },
      ],
    };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [notReady] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    expect(Array.from(card.querySelectorAll('.worker-card__header .pill-sm')).map((e) => e.textContent)).toEqual(['acme', 'Connected', 'Not ready']);
    const warning = card.querySelector('.info-strip--warning')!.textContent!;
    expect(warning).toContain('Takes no work: check Warehouse logins failed: the login of sales (warehouse) cannot reach the warehouse');
    expect(warning).toContain('worker_not_ready');
    const rows = Array.from(card.querySelectorAll('tr.worker-check')).map((r) => Array.from(r.querySelectorAll('td')).map((td) => td.textContent));
    expect(rows[0].slice(0, 3)).toEqual(['Kubernetes permissions', 'Passed', new Date('2026-12-06T09:59:00Z').toLocaleString()]);
    expect(rows[1].slice(0, 3)).toEqual(['Images', 'Running', 'never']);
    expect(rows[2].slice(0, 2)).toEqual(['Warehouse logins', 'Failed']);
    expect(rows[2][3]).toContain('password authentication failed');
    expect(rows[3].slice(0, 3)).toEqual(['Policy file', 'Passed', 'watched']);
  });

  it('says a paused worker takes no new work while its running Jobs finish', async () => {
    const paused: WorkerDTO = {
      ...CONNECTED, ready: false, failed_check: 'pause',
      checks: [
        { check: 'pause', passed: false, problem: 'paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)', checked_at: null, running: false },
        { check: 'policy_file', passed: true, problem: '', checked_at: null, running: false },
      ],
    };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [paused] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    expect(Array.from(card.querySelectorAll('.worker-card__header .pill-sm')).map((e) => e.textContent)).toEqual(['acme', 'Connected', 'Paused']);
    const warning = card.querySelector('.info-strip--warning')!.textContent!;
    expect(warning).toContain('Takes no new work: paused by the customer (the key paused of ConfigMap continuo-worker-settings is true).');
    expect(warning).toContain('The Jobs already running finish');
    expect(warning).toContain('worker_not_ready');
    const rows = Array.from(card.querySelectorAll('tr.worker-check')).map((r) => Array.from(r.querySelectorAll('td')).map((td) => td.textContent));
    expect(rows[0].slice(0, 3)).toEqual(['Pause switch', 'Failed', 'watched']);
  });

  it('says a check that failed again leaves the worker taking work', async () => {
    const ready: WorkerDTO = { ...CONNECTED, checks: [
      { check: 'quota', passed: false, problem: 'the ResourceQuota team allows 10 pods', checked_at: '2026-12-06T09:59:00Z', running: false, off: false },
    ] };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [ready] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    expect(Array.from(card.querySelectorAll('.worker-card__header .pill-sm')).map((e) => e.textContent)).toContain('Ready');
    expect(card.querySelector('.info-strip--warning')!.textContent).toContain('Namespace quota failed when checked again. The worker still takes work');
  });

  it('says a worker whose node telemetry check failed still takes work, and why it failed', async () => {
    const ready: WorkerDTO = { ...CONNECTED, checks: [
      { check: 'quota', passed: true, problem: '', checked_at: '2026-12-06T09:59:00Z', running: false, off: false },
      { check: 'node_telemetry', passed: false, problem: "a Job pod cannot reach the worker's telemetry port at worker:8101 (i/o timeout)", checked_at: '2026-12-06T09:59:00Z', running: false, off: false },
    ] };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [ready] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    expect(Array.from(card.querySelectorAll('.worker-card__header .pill-sm')).map((e) => e.textContent)).toContain('Ready');
    const warnings = Array.from(card.querySelectorAll('.info-strip--warning')).map((e) => e.textContent);
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain("Check Node telemetry failed: a Job pod cannot reach the worker's telemetry port at worker:8101 (i/o timeout).");
    expect(warnings[0]).toContain('The worker still takes work, and every Job runs as before');
  });

  it('shows no warning before the worker looked at its node telemetry', async () => {
    const ready: WorkerDTO = { ...CONNECTED, checks: [
      { check: 'node_telemetry', passed: false, problem: 'not checked yet', checked_at: null, running: false, off: false },
    ] };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [ready] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    expect(container.querySelector('.worker-card .info-strip--warning')).toBeNull();
  });

  it('counts the network policy check as a start-up check: failed again, it leaves the worker taking work', async () => {
    const ready: WorkerDTO = { ...CONNECTED, checks: [
      { check: 'network_policy', passed: false, problem: 'a Job pod reached the Kubernetes API server at 10.96.0.1:443', checked_at: '2026-12-06T09:59:00Z', running: false, off: false },
    ] };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [ready] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    expect(card.querySelector('.info-strip--warning')!.textContent).toContain('Job network policy failed when checked again. The worker still takes work');
  });

  it('shows a check that is off, with why, and counts it as no failure', async () => {
    const reason = 'switched off: the install puts no Job network policy in the worker\'s namespace (WORKER_JOB_NETWORK_POLICY is off), so nothing limits what a Job pod reaches';
    const ready: WorkerDTO = { ...CONNECTED, checks: [
      { check: 'quota', passed: true, problem: '', checked_at: '2026-12-06T09:59:00Z', running: false, off: false },
      { check: 'network_policy', passed: false, problem: reason, checked_at: null, running: false, off: true },
    ] };
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [ready] })));
    const { container } = renderPage();
    expect(await screen.findByText('analytics')).toBeInTheDocument();
    const card = container.querySelector('.worker-card')!;
    const rows = Array.from(card.querySelectorAll('tr.worker-check')).map((r) => Array.from(r.querySelectorAll('td')).map((td) => td.textContent));
    expect(rows[1].slice(0, 3)).toEqual(['Job network policy', 'Off', 'never']);
    expect(rows[1][3]).toContain('nothing limits what a Job pod reaches');
    expect(card.querySelector('.info-strip--warning')).toBeNull();
  });

  it('asks the worker to run its checks again from its button, and shows a refusal below it', async () => {
    const posts: string[] = [];
    let refuse = false;
    vi.stubGlobal('fetch', vi.fn((url: string, init?: RequestInit) => {
      if (init?.method === 'POST') {
        posts.push(url);
        return refuse ? answer({ error: 'operator role required' }, false, 403) : answer({ requested: true }, true, 202);
      }
      return answer({ workers: [CONNECTED] });
    }));
    const { container } = renderPage();
    const button = await screen.findByRole('button', { name: '↻ Run checks again' });
    fireEvent.click(button);
    expect(await screen.findByRole('button', { name: 'Asked' })).toBeInTheDocument();
    expect(posts).toEqual(['/api/workers/acme/analytics/checks']);

    refuse = true;
    await act(async () => { await new Promise((r) => setTimeout(r, 3100)); });
    fireEvent.click(await screen.findByRole('button', { name: '↻ Run checks again' }));
    expect(await screen.findByText(/operator role required/)).toBeInTheDocument();
    expect(container.querySelector('.worker-card .info-strip--error')).toBeTruthy();
  });

  it('shows an empty state when no worker has connected', async () => {
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [], read_at: null })));
    renderPage();
    expect(await screen.findByText('No worker has connected yet.')).toBeInTheDocument();
  });

  it('shows a failed read as an error strip', async () => {
    vi.stubGlobal('fetch', vi.fn(() => answer({ error: 'down' }, false, 500)));
    const { container } = renderPage();
    await screen.findByText(/responded 500/);
    expect(container.querySelector('.info-strip--error')).toBeTruthy();
  });

  it('reads the workers again every 10 s', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const fetchMock = vi.fn(() => answer({ workers: [CONNECTED] }));
    vi.stubGlobal('fetch', fetchMock);
    renderPage();
    await screen.findByText('analytics');
    const before = fetchMock.mock.calls.length;
    await act(async () => { vi.advanceTimersByTime(10_000); });
    expect(fetchMock.mock.calls.length).toBe(before + 1);
  });

  it('goes back to the dashboard from its back link', async () => {
    vi.stubGlobal('fetch', vi.fn(() => answer({ workers: [] })));
    renderPage();
    fireEvent.click(await screen.findByRole('button', { name: '← Back' }));
    expect(await screen.findByText('HOME')).toBeInTheDocument();
  });
});
