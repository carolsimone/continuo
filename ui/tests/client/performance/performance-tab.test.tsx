// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, within } from '@testing-library/react';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import DetailPage from '../../../src/client/DetailPage';
import NodeDetailPage from '../../../src/client/NodeDetailPage';
import type { SchedulePerformance } from '../../../src/client/types';
import { NODES, PERFORMANCE, timedRun } from '../fixtures/schedule-performance';

const NOTICE = /Can't read the latest data/;

// A server with the schedule daily, whose last run is the given one. performance answers the
// reads of the Performance tab, which are kept in performanceReads.
let performance: () => Response;
let performanceReads: string[];
let lastRunStatus: string;

const json = (body: unknown) => new Response(JSON.stringify(body), { status: 200 });
const theLast = (runs: number): SchedulePerformance => ({
  runs: Array.from({ length: runs }, (_, i) => timedRun(31 - i, 60_000)), nodes: NODES,
});

async function answer(url: string): Promise<Response> {
  const [path] = url.split('?');
  switch (path) {
    case '/api/schedules': return json({ schedules: [{ schedule_name: 'daily', last_run_id: 'run-26' }] });
    case '/api/schedules/daily/runs': return json({ runs: PERFORMANCE.runs, total_count: 41 });
    case '/api/schedules/daily/performance':
      performanceReads.push(url);
      return performance();
    case '/api/runs/run-26': return json({ ...timedRun(26, 90_000), status: lastRunStatus });
    case '/api/runs/run-26/tasks': return json({ tasks: [], total_count: 0 });
    case '/api/runs/run-26/attempts': return json({ attempts: [], total_count: 0 });
    case '/api/nodes/shop/analytics/orders/runs': return json({ tasks: [] });
    default: return json({ nodes: [], edges: [] });
  }
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  performance = () => json(PERFORMANCE);
  performanceReads = [];
  lastRunStatus = 'succeeded';
  vi.stubGlobal('fetch', (input: RequestInfo | URL) => answer(String(input)));
});
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); });

let address: string;
function Address() {
  const { pathname, search } = useLocation();
  address = pathname + search;
  return null;
}

async function open(path: string) {
  const { pathname, search } = new URL(path, 'http://ui');
  const page = render(
    <MemoryRouter initialEntries={[{ pathname, search, state: { last_run_id: 'run-26' } }]}>
      <Address />
      <Routes>
        <Route path="/schedule/:name" element={<DetailPage />} />
        <Route path="/schedule/:name/latest" element={<DetailPage mode="latest" />} />
        <Route path="/node/:fqn" element={<NodeDetailPage />} />
      </Routes>
    </MemoryRouter>,
  );
  await advance(0);
  return page;
}

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
const press = async (element: HTMLElement) => { fireEvent.click(element); await advance(0); };
const barsShown = () => within(screen.getByRole('list', { name: /Node time and length/ })).getAllByRole('listitem').length;

describe('the Performance tab of a schedule', () => {
  it('is the third tab, and its times are read when it opens', async () => {
    await open('/schedule/daily');
    expect(screen.getAllByRole('tab').map(tab => tab.textContent)).toEqual(['Run', 'Past runs41', 'Performance']);
    expect(performanceReads).toEqual([]);

    await press(screen.getByRole('tab', { name: 'Performance' }));

    expect(address).toBe('/schedule/daily?panel=performance');
    expect(performanceReads).toEqual(['/api/schedules/daily/performance?runs=14']);
    expect(barsShown()).toBe(2);
    expect(screen.getByRole('link', { name: 'orders' })).toBeInTheDocument();
  });

  it('shows the last 7, 14 or 30 runs, as chosen, and keeps the choice in its address', async () => {
    performance = () => json(theLast(14));
    await open('/schedule/daily?panel=performance');
    const choice = screen.getByRole('combobox', { name: 'Show' });
    expect(choice).toHaveDisplayValue('last 14 runs');
    expect(within(choice).getAllByRole('option').map(o => o.textContent)).toEqual(['last 7 runs', 'last 14 runs', 'last 30 runs']);

    performance = () => json(theLast(30));
    fireEvent.change(choice, { target: { value: '30' } });
    await advance(0);
    expect(performanceReads.at(-1)).toBe('/api/schedules/daily/performance?runs=30');
    expect(address).toBe('/schedule/daily?panel=performance&runs=30');
    expect(barsShown()).toBe(30);

    fireEvent.change(choice, { target: { value: '14' } });
    await advance(0);
    expect(address).toBe('/schedule/daily?panel=performance');
  });

  it.each([['7', '7'], ['12', '14'], ['many', '14']])('opens with the runs its address names: %s', async (named, runs) => {
    await open(`/schedule/daily?panel=performance&runs=${named}`);
    expect(performanceReads).toEqual([`/api/schedules/daily/performance?runs=${runs}`]);
    expect(screen.getByRole('combobox', { name: 'Show' })).toHaveValue(runs);
  });

  it('reads the times again when the last run ends', async () => {
    lastRunStatus = 'running';
    await open('/schedule/daily?panel=performance');
    expect(performanceReads).toHaveLength(1);
    await advance(5_000);
    expect(performanceReads).toHaveLength(1);

    lastRunStatus = 'succeeded';
    performance = () => json(theLast(3));
    await advance(5_000);
    expect(performanceReads).toHaveLength(2);
    expect(barsShown()).toBe(3);
  });

  it('keeps the times it has while another tab is open', async () => {
    await open('/schedule/daily?panel=performance');
    await press(screen.getByRole('tab', { name: 'Run' }));
    performance = () => new Response('Bad Gateway', { status: 502 });
    await press(screen.getByRole('tab', { name: 'Performance' }));
    expect(barsShown()).toBe(2);
  });

  it('says that a read failed, and reads again until one lands', async () => {
    performance = () => new Response('Bad Gateway', { status: 502 });
    await open('/schedule/daily?panel=performance');
    expect(screen.getAllByText(NOTICE)).toHaveLength(1);
    expect(screen.getByText('Performance unavailable')).toBeInTheDocument();

    performance = () => json(PERFORMANCE);
    await advance(5_000);
    expect(screen.queryByText(NOTICE)).toBeNull();
    expect(barsShown()).toBe(2);
  });

  it('says that it still shows the runs of the choice before, until those of the new one are read', async () => {
    performance = () => json(theLast(14));
    await open('/schedule/daily?panel=performance');
    // There from the start, so that a screen reader says what comes into it.
    const stillShown = screen.getByRole('combobox', { name: 'Show' }).parentElement!.querySelector('[role="status"]')!;
    expect(stillShown).toBeEmptyDOMElement();

    performance = () => new Response('Bad Gateway', { status: 502 });
    fireEvent.change(screen.getByRole('combobox', { name: 'Show' }), { target: { value: '30' } });
    await advance(0);
    expect(barsShown()).toBe(14);
    expect(stillShown).toHaveTextContent('Still shown: last 14 runs.');

    performance = () => json(theLast(30));
    await advance(5_000);
    expect(barsShown()).toBe(30);
    expect(stillShown).toBeEmptyDOMElement();
  });

  it('says so when no run of the schedule has ended', async () => {
    performance = () => json({ runs: [], nodes: [] });
    await open('/schedule/daily?panel=performance');
    expect(screen.getByText('No completed run yet.')).toBeInTheDocument();
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.getByRole('combobox', { name: 'Show' })).toBeInTheDocument();
  });

  it('has the runs and no table when no node of theirs is known', async () => {
    performance = () => json({ runs: [timedRun(26, 2_000, { status: 'failed', node_time: null })], nodes: [] });
    await open('/schedule/daily?panel=performance');
    expect(barsShown()).toBe(1);
    expect(screen.queryByRole('table')).toBeNull();
  });

  it('opens the page of a node, whose way back leads to the same tab with the same runs', async () => {
    await open('/schedule/daily?panel=performance&runs=7');
    await press(screen.getByRole('link', { name: 'orders' }));
    expect(address).toBe('/node/shop.analytics.orders');
    await press(screen.getByText('← Back to daily'));
    expect(address).toBe('/schedule/daily?panel=performance&runs=7');
    expect(barsShown()).toBe(2);
  });

  it('is not read by the page of the latest graph, which has no tabs', async () => {
    await open('/schedule/daily/latest?panel=performance');
    expect(performanceReads).toEqual([]);
  });
});
