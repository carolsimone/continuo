// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { Link, MemoryRouter, Route, Routes, useLocation, useNavigate } from 'react-router';
import DetailPage from '../../src/client/DetailPage';
import NodeDetailPage from '../../src/client/NodeDetailPage';
import RunRedirect from '../../src/client/RunRedirect';
import { RunServer } from './fixtures/run-server';
import type { RunStatus } from '../../src/server/generated/vocabulary.gen';

const PAST_RUN_STRIP = /Viewing the past run/;
const NOT_OPENED = /could not be opened/;

let server: RunServer;
beforeEach(() => {
  // Only the interval is faked: the pages poll through it, and the reads run on microtasks.
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  server = new RunServer();
  vi.stubGlobal('fetch', server.fetch);
});
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); });

// The browser around the page: its address, its Back button and a link to a schedule's page.
let address: string;
function Browser() {
  const { pathname, search } = useLocation();
  const navigate = useNavigate();
  address = pathname + search;
  return (
    <>
      <button type="button" onClick={() => navigate(-1)}>browser back</button>
      <Link to="/schedule/daily">open the run page</Link>
    </>
  );
}

const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
// What a press or a poll starts can take several reads, one after the other.
const settle = async () => { for (let i = 0; i < 5; i += 1) await wait(0); };
const nextPoll = async () => { await wait(5000); await settle(); };
const press = async (element: HTMLElement) => { fireEvent.click(element); await settle(); };

async function open(path: string) {
  const page = render(
    <MemoryRouter initialEntries={[path]}>
      <Browser />
      <Routes>
        <Route path="/schedule/:name" element={<DetailPage />} />
        <Route path="/schedule/:name/latest" element={<DetailPage mode="latest" />} />
        <Route path="/node/:fqn" element={<NodeDetailPage />} />
        <Route path="/run/:id" element={<RunRedirect />} />
      </Routes>
    </MemoryRouter>,
  );
  await settle();
  return page;
}

const button = (name: string | RegExp) => screen.getByRole('button', { name });
const link = (name: string) => screen.getByRole('link', { name });
const runShown = () => screen.queryAllByText(/^node_of_/).map(name => name.textContent);
const pageStatus = () => document.querySelector('.detail-scheduler-name + .pill')?.textContent;
const readsOf = (id: string) => server.reads.filter(path => path.startsWith(`/api/runs/${id}`));

describe('a link to a run', () => {
  it('shows an older run, and goes on showing it when the page reads which run is the newest and when a newer one starts', async () => {
    server.add('older', 'failed');
    server.add('newest', 'succeeded');
    await open('/run/older');
    expect(address).toBe('/schedule/daily?run=older');
    expect(runShown()).toEqual(['node_of_older']);
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();

    await nextPoll();
    expect(runShown()).toEqual(['node_of_older']);

    server.add('newer', 'running');
    await nextPoll();
    expect(runShown()).toEqual(['node_of_older']);
    expect(address).toBe('/schedule/daily?run=older');
    // The run has ended, so each read of it is made once: the first one finds its schedule.
    expect(readsOf('older').sort()).toEqual([
      '/api/runs/older', '/api/runs/older', '/api/runs/older/attempts', '/api/runs/older/graph',
      '/api/runs/older/live-numbers', '/api/runs/older/tasks',
    ]);
  });

  it.each([
    ['of a schedule', 'daily'],
    ['of a single node, whose schedule is not in the list', 'single-node-run-ab12'],
  ])('follows an active run %s to its end', async (_which, schedule) => {
    server.add('active', 'running', { schedule });
    await open('/run/active');
    const status = () => screen.getByText('node_of_active').closest('tr')!.querySelector('.pill-sm')!.textContent;
    expect(status()).toBe('running');
    expect(button(/Start run/)).toBeDisabled();
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();

    await nextPoll();
    expect(status()).toBe('running');

    server.end('active');
    await nextPoll();
    expect(status()).toBe('succeeded');
    expect(button(/Start run/)).toBeEnabled();
    // Past runs are read again, as the run is one of them now.
    expect(screen.getByRole('tab', { name: /Past runs/ })).toHaveTextContent('1');

    const readsAtTheEnd = readsOf('active').length;
    await nextPoll();
    expect(readsOf('active')).toHaveLength(readsAtTheEnd);
  });

  it.each([
    ['the run page', '', 'node_of_hourly-run'],
    ['the latest graph', '/latest', null],
  ])('to a run of another schedule leads to the page of that schedule, on %s', async (_which, page, node) => {
    server.listed.add('hourly');
    server.add('hourly-run', 'failed', { schedule: 'hourly' });
    server.add('hourly-newest', 'succeeded', { schedule: 'hourly' });
    await open(`/schedule/daily${page}?run=hourly-run&status=failed`);
    expect(address).toBe(`/schedule/hourly${page}?run=hourly-run&status=failed`);
    expect(document.querySelector('.detail-scheduler-name')).toHaveTextContent('hourly');
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
    if (node) expect(runShown()).toEqual([node]);
  });

  it('follows an active run to its end while a newer one runs', async () => {
    server.add('older', 'running');
    server.add('newest', 'running');
    await open('/run/older');
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
    const statusShown = () => screen.getByText(/^Status:/).textContent;
    expect(statusShown()).toBe('Status: running');

    server.end('older', 'failed');
    await nextPoll();
    expect(statusShown()).toBe('Status: failed');
    expect(runShown()).toEqual(['node_of_older']);
    // Past runs are read again, as the run is one of them now.
    expect(screen.getByRole('tab', { name: /Past runs/ })).toHaveTextContent('1');
  });

  it('shows the newest run as the newest, until a newer one starts', async () => {
    server.add('newest', 'failed');
    await open('/run/newest');
    expect(runShown()).toEqual(['node_of_newest']);
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();
    expect(button('↺ Rerun')).toBeEnabled();

    server.add('newer', 'succeeded');
    await nextPoll();
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
    expect(runShown()).toEqual(['node_of_newest']);
    expect(button('↺ Rerun')).toBeDisabled();
    expect(button('↺ Rerun')).toHaveAttribute('title', 'A newer run has ended. Rerun only the latest run');

    await press(button('Back to latest run'));
    expect(address).toBe('/schedule/daily');
    expect(runShown()).toEqual(['node_of_newer']);
  });

  it('follows the run that is started after it to its end', async () => {
    server.add('linked', 'succeeded');
    await open('/run/linked');
    server.add('newer', 'running');
    await nextPoll();
    expect(button(/Start run/)).toBeDisabled();
    expect(button('Return to live run')).toBeInTheDocument();

    server.end('newer');
    await nextPoll();
    expect(button(/Start run/)).toBeEnabled();
    expect(button('Back to latest run')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Past runs/ })).toHaveTextContent('2');
    expect(runShown()).toEqual(['node_of_linked']);
  });

  it('offers no rerun of a run before the page knows whether it is the newest', async () => {
    server.add('older', 'failed');
    server.add('newest', 'succeeded');
    let answerList = () => {};
    const listRead = new Promise<void>(resolve => { answerList = resolve; });
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      if (String(input) === '/api/schedules') await listRead;
      return server.fetch(input);
    });
    await open('/schedule/daily?run=older');
    expect(runShown()).toEqual(['node_of_older']);
    expect(button('↺ Rerun')).toBeDisabled();
    expect(button('↺ Rerun')).not.toHaveAttribute('title', expect.stringContaining('newer run'));

    answerList();
    await settle();
    expect(button('↺ Rerun')).toBeDisabled();
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
  });

  it('gives a run its release, though it is on no page of Past runs that was read', async () => {
    server.add('oldest', 'succeeded', { release: 'rel-1' });
    for (let i = 0; i < 11; i += 1) server.add(`run-${i}`, 'succeeded', { release: 'rel-2' });
    await open('/schedule/daily?run=oldest');
    expect(link('rel-1')).toHaveAttribute('href', '/releases/rel-1');
    expect(screen.queryByRole('link', { name: 'rel-2' })).toBeNull();
  });

  it.each([
    ['that run-controller does not have', 'gone'],
    ['that is no run id', 'not/a run'],
  ])('says that a run %s could not be opened, reads it once, and leads back to the latest run', async (_which, id) => {
    server.add('newest', 'succeeded');
    await open(`/schedule/daily?run=${encodeURIComponent(id)}`);
    expect(screen.getByText(NOT_OPENED)).toHaveTextContent(id);
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();
    expect(screen.queryByText(/Can.t read the latest data/)).toBeNull();
    expect(button('↺ Rerun')).toBeDisabled();

    const reads = readsOf(encodeURIComponent(id)).length;
    await nextPoll();
    await nextPoll();
    expect(readsOf(encodeURIComponent(id))).toHaveLength(reads);

    await press(button('Back to latest run'));
    expect(address).toBe('/schedule/daily');
    expect(screen.queryByText(NOT_OPENED)).toBeNull();
    expect(runShown()).toEqual(['node_of_newest']);
  });

  it('that is no run id is read once on the page of a schedule that never ran', async () => {
    await open('/schedule/daily?run=not%2Fa%20run');
    expect(screen.getByText(NOT_OPENED)).toBeInTheDocument();
    const reads = readsOf('not').length;
    await nextPoll();
    expect(readsOf('not')).toHaveLength(reads);
    expect(screen.queryByText(/Can.t read the latest data/)).toBeNull();

    await press(button('Back to latest run'));
    expect(screen.getByText('No runs yet.')).toBeInTheDocument();
  });

  it.each([
    ['that run-controller does not have', 'gone'],
    ['that is no run id', 'not/a run'],
  ])('%s leaves the latest graph on screen', async (_which, id) => {
    server.add('newest', 'succeeded');
    await open(`/schedule/daily/latest?run=${encodeURIComponent(id)}`);
    expect(screen.getByText(NOT_OPENED)).toHaveTextContent(id);
    expect(document.querySelector('.detail-graph-card')).toHaveTextContent('shop');
  });
});

describe('a schedule the schedule list does not name', () => {
  const SCHEDULE = 'single-node-run-ab12';
  const page = `/schedule/${SCHEDULE}`;
  const add = (id: string, status: RunStatus = 'succeeded') => server.add(id, status, { schedule: SCHEDULE });

  it('shows the newer of its two past runs while the address names no run', async () => {
    add('first', 'failed');
    add('rerun');
    await open(page);
    expect(address).toBe(page);
    expect(runShown()).toEqual(['node_of_rerun']);
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();
    expect(pageStatus()).toBe('succeeded');
  });

  it('leads back to its newest past run from a run continuo does not have', async () => {
    add('first', 'failed');
    add('rerun');
    await open(`${page}?run=gone`);
    expect(screen.getByText(NOT_OPENED)).toHaveTextContent('gone');

    await press(button('Back to latest run'));
    expect(address).toBe(page);
    expect(screen.queryByText(NOT_OPENED)).toBeNull();
    expect(runShown()).toEqual(['node_of_rerun']);
  });

  it('shows the older of its two past runs as a past run, with the way back to the newer one', async () => {
    add('first', 'failed');
    add('rerun');
    await open(`${page}?run=first`);
    expect(runShown()).toEqual(['node_of_first']);
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
    expect(button('↺ Rerun')).toHaveAttribute('title', 'A newer run has ended. Rerun only the latest run');

    await press(button('Back to latest run'));
    expect(address).toBe(page);
    expect(runShown()).toEqual(['node_of_rerun']);
  });

  it('leads to its newer past run with a press on the row of the older one on screen', async () => {
    add('first', 'failed');
    add('rerun');
    await open(`${page}?run=first&panel=runs`);
    await press(document.querySelectorAll<HTMLElement>('.run-row')[1]);
    expect(address).toBe(`${page}?panel=runs`);
    await press(screen.getByRole('tab', { name: /^Run$/ }));
    expect(runShown()).toEqual(['node_of_rerun']);
  });

  it('shows an active run the address names as its newest run, while it runs and once it has ended', async () => {
    add('first', 'failed');
    add('rerun', 'running');
    await open(`${page}?run=rerun`);
    expect(runShown()).toEqual(['node_of_rerun']);
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();
    expect(button(/Start run/)).toBeDisabled();

    server.end('rerun', 'failed');
    await nextPoll();
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();
    expect(button('↺ Rerun')).toBeEnabled();
  });

  it('leads back to its active run from an older one chosen in Past runs, and follows it to its end', async () => {
    add('first', 'failed');
    add('second');
    add('active', 'running');
    await open(`${page}?run=active&panel=runs`);
    // The rows: the current run, second, first.
    await press(document.querySelectorAll<HTMLElement>('.run-row')[2]);
    expect(address).toBe(`${page}?run=first&panel=runs`);
    expect(button(/Start run/)).toBeDisabled();

    await press(button('Return to live run'));
    // Neither the list nor Past runs have the run, so the address goes on naming it for a reload.
    expect(address).toBe(`${page}?run=active&panel=runs`);
    await press(document.querySelectorAll<HTMLElement>('.run-row')[1]);
    await press(document.querySelectorAll<HTMLElement>('.run-row')[0]);
    expect(address).toBe(`${page}?run=active&panel=runs`);
    await press(screen.getByRole('tab', { name: /^Run$/ }));
    expect(runShown()).toEqual(['node_of_active']);

    server.end('active');
    await nextPoll();
    expect(pageStatus()).toBe('succeeded');
    expect(screen.getByRole('tab', { name: /Past runs/ })).toHaveTextContent('3');
  });

  it('leads back to a run that ended while an older page of Past runs was open', async () => {
    for (let i = 1; i <= 11; i += 1) add(`run-${i}`);
    add('active', 'running');
    await open(`${page}?run=active&panel=runs`);
    await press(button('Older'));
    server.end('active');
    await nextPoll();
    const rows = document.querySelectorAll<HTMLElement>('.run-row');
    await press(rows[rows.length - 1]);
    expect(address).toBe(`${page}?run=run-1&panel=runs`);

    await press(button('Back to latest run'));
    await press(screen.getByRole('tab', { name: /^Run$/ }));
    expect(runShown()).toEqual(['node_of_active']);
  });

  it('moves to a run that started and ended elsewhere, and lists it in Past runs', async () => {
    add('first', 'failed');
    await open(page);
    expect(runShown()).toEqual(['node_of_first']);

    add('rerun');
    await nextPoll();
    expect(runShown()).toEqual(['node_of_rerun']);
    expect(pageStatus()).toBe('succeeded');
    expect(screen.getByRole('tab', { name: /Past runs/ })).toHaveTextContent('2');
  });

  it('says that it has no run before its first one has ended, then shows that one', async () => {
    add('only', 'running');
    await open(page);
    expect(screen.getByText('No runs yet.')).toBeInTheDocument();

    server.end('only');
    await nextPoll();
    expect(runShown()).toEqual(['node_of_only']);
    expect(screen.getByRole('tab', { name: /Past runs/ })).toHaveTextContent('1');
  });

  it('keeps the run on screen while its newest past run cannot be read, and says so', async () => {
    add('first', 'failed');
    await open(page);
    let down = true;
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => (
      down && String(input).startsWith(`/api/schedules/${SCHEDULE}/runs`)
        ? new Response(JSON.stringify({ error: '14 UNAVAILABLE' }), { status: 500 })
        : server.fetch(input)
    ));
    await nextPoll();
    expect(runShown()).toEqual(['node_of_first']);
    expect(screen.getByText(/Can.t read the latest data/)).toBeInTheDocument();

    down = false;
    add('rerun');
    await nextPoll();
    expect(runShown()).toEqual(['node_of_rerun']);
    expect(screen.queryByText(/Can.t read the latest data/)).toBeNull();
  });

  it('has no graph on the page of the latest graph, which calls none of its ended runs active', async () => {
    add('first');
    await open(`${page}/latest`);
    expect(screen.getByText('This schedule does not have a dependency graph yet.')).toBeInTheDocument();
  });

  it('offers no rerun of a run before its past runs are read', async () => {
    add('first', 'failed');
    add('rerun');
    let answerPastRuns = () => {};
    const pastRunsRead = new Promise<void>(resolve => { answerPastRuns = resolve; });
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      if (String(input).startsWith(`/api/schedules/${SCHEDULE}/runs`)) await pastRunsRead;
      return server.fetch(input);
    });
    await open(`${page}?run=first`);
    expect(runShown()).toEqual(['node_of_first']);
    expect(button('↺ Rerun')).toBeDisabled();

    answerPastRuns();
    await settle();
    expect(button('↺ Rerun')).toHaveAttribute('title', 'A newer run has ended. Rerun only the latest run');
  });

  it('goes on showing its newest past run while an older page of Past runs is open', async () => {
    for (let i = 1; i <= 11; i += 1) add(`run-${i}`);
    await open(`${page}?panel=runs`);
    await press(button('Older'));
    expect(document.querySelectorAll('.run-row')).toHaveLength(1);
    await press(screen.getByRole('tab', { name: /^Run$/ }));
    expect(runShown()).toEqual(['node_of_run-11']);
  });
});

describe('the run chosen in Past runs', () => {
  const pastRuns = () => Array.from(document.querySelectorAll<HTMLElement>('.run-row'));
  const openTab = (name: RegExp) => press(screen.getByRole('tab', { name }));

  it('is in the address, and the Back button of the browser returns to the run chosen before', async () => {
    for (const id of ['first', 'second', 'third']) server.add(id, 'succeeded');
    await open('/schedule/daily?panel=runs');
    await press(pastRuns()[1]);
    expect(address).toBe('/schedule/daily?panel=runs&run=second');
    await press(pastRuns()[2]);
    expect(address).toBe('/schedule/daily?panel=runs&run=first');

    await press(button('browser back'));
    expect(address).toBe('/schedule/daily?panel=runs&run=second');
    expect(pastRuns().map(row => row.classList.contains('run-row--selected'))).toEqual([false, true, false]);
    await openTab(/^Run$/);
    expect(runShown()).toEqual(['node_of_second']);
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
  });

  it('leaves the address with a press on Current run, and with one on the way back to the latest run', async () => {
    server.add('past', 'succeeded');
    server.add('current', 'running');
    await open('/schedule/daily?panel=runs');
    await press(pastRuns()[1]);
    expect(address).toBe('/schedule/daily?panel=runs&run=past');
    await press(pastRuns()[0]);
    expect(address).toBe('/schedule/daily?panel=runs');

    await press(pastRuns()[1]);
    await press(button('Return to live run'));
    expect(address).toBe('/schedule/daily?panel=runs');
    await openTab(/^Run$/);
    expect(runShown()).toEqual(['node_of_current']);
  });

  it('stays in the address while the schedule list names no other run to go to', async () => {
    server.add('single', 'running', { schedule: 'single-node-run-ab12' });
    await open('/run/single');
    const seen = async () => { await openTab(/^Run$/); return [address.includes('run=single'), runShown()]; };
    await openTab(/Past runs/);
    await press(pastRuns()[0]);
    expect(await seen()).toEqual([true, ['node_of_single']]);

    server.end('single');
    await nextPoll();
    await openTab(/Past runs/);
    await press(pastRuns()[0]);
    expect(await seen()).toEqual([true, ['node_of_single']]);
  });

  it.each([
    ['↺ Rerun', 'Rerun this run'],
    ['↪ Rebase onto live release', 'Rebase onto live release'],
  ])('closes the dialog of %s when the browser goes to another run, for good', async (action, title) => {
    server.add('past', 'succeeded');
    server.add('newest', 'failed');
    server.livePromotionSeq = 2;
    await open('/schedule/daily?panel=runs&run=past');
    await press(button('Back to latest run'));
    await press(button(action));
    expect(screen.getByRole('dialog', { name: title })).toBeInTheDocument();

    await press(button('browser back'));
    expect(address).toBe('/schedule/daily?panel=runs&run=past');
    expect(screen.queryByRole('dialog')).toBeNull();
    await press(button('Back to latest run'));
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('adds no entry to the history of the browser with a press that changes nothing', async () => {
    server.add('past', 'succeeded');
    server.add('current', 'running');
    await open('/schedule/daily?panel=runs');
    await press(pastRuns()[1]);
    await press(pastRuns()[0]);
    await press(pastRuns()[0]);
    await press(button('browser back'));
    expect(address).toBe('/schedule/daily?panel=runs&run=past');
  });

  it('is in the address of the latest graph too', async () => {
    server.add('past', 'failed');
    server.add('newest', 'succeeded');
    await open('/schedule/daily/latest');
    await press(pastRuns()[1]);
    expect(address).toBe('/schedule/daily/latest?run=past');
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();
    expect(screen.getByText('Status: failed')).toBeInTheDocument();

    await press(button('Back to latest run'));
    expect(address).toBe('/schedule/daily/latest');
    expect(screen.queryByText(PAST_RUN_STRIP)).toBeNull();
  });

  it('is described on the latest graph from its own read when the address alone names it', async () => {
    server.add('past', 'running');
    server.add('newest', 'succeeded');
    await open('/schedule/daily/latest?run=past');
    expect(screen.getByText('Status: running')).toBeInTheDocument();
    server.end('past', 'failed');
    await nextPoll();
    expect(screen.getByText('Status: failed')).toBeInTheDocument();
    expect(readsOf('past')).not.toContain('/api/runs/past/tasks');
  });
});

describe('the view and the filter of a run', () => {
  const failedRun = (id: string) => server.add(id, 'failed', {
    tasks: [
      { node: `node_of_${id}`, status: 'succeeded' },
      { node: 'orders', status: 'failed' }, { node: 'orders_daily', status: 'skipped' }, { node: 'refunds', status: 'failed' },
    ],
  });
  const searchBox = () => screen.getByPlaceholderText('Filter nodes…') as HTMLInputElement;
  const search = async (text: string) => { fireEvent.change(searchBox(), { target: { value: text } }); await settle(); };
  const nodes = () => Array.from(document.querySelectorAll('.nodes-node-name'), name => name.textContent);
  const boxes = () => Array.from(document.querySelectorAll('.swim-node'), box => box.textContent);

  it('are in the address, where List and All are nothing, and add no entry to the history of the browser', async () => {
    failedRun('only');
    await open('/schedule/daily/latest');
    // The entry before, which Back must return to with one press.
    await press(link('open the run page'));
    await press(button('Graph'));
    expect(address).toBe('/schedule/daily?view=graph');
    await press(button('List'));
    expect(address).toBe('/schedule/daily');

    await press(button('Failed 3'));
    expect(address).toBe('/schedule/daily?status=failed');
    await search('orders');
    expect(address).toBe('/schedule/daily?status=failed&search=orders');
    expect(nodes()).toEqual(['orders', 'orders_daily']);
    await press(button('Running 0'));
    expect(address).toBe('/schedule/daily?status=running&search=orders');
    await press(button('All 4'));
    await search('');
    expect(address).toBe('/schedule/daily');

    await press(button('browser back'));
    expect(address).toBe('/schedule/daily/latest');
  });

  it('show the List with every node when the address has a word they do not know', async () => {
    failedRun('only');
    await open('/schedule/daily?view=table&status=late');
    expect(nodes()).toHaveLength(4);
    expect(button('List')).toHaveClass('on');
    expect(button('All 4')).toHaveClass('on');
  });

  it('are as they were when the page of a node leads back: a past run in the Graph', async () => {
    failedRun('past');
    server.add('newest', 'succeeded');
    await open('/run/past');
    await press(button('Graph'));
    await press(link('orders'));
    expect(address).toBe('/node/shop.marts.orders');

    await press(button('← Back to daily'));
    expect(address).toBe('/schedule/daily?run=past&view=graph');
    expect(boxes()).toEqual(expect.arrayContaining(['node_of_past', 'orders', 'orders_daily', 'refunds']));
    expect(screen.getByText(PAST_RUN_STRIP)).toBeInTheDocument();

    await press(link('orders'));
    await press(button('browser back'));
    expect(address).toBe('/schedule/daily?run=past&view=graph');
    expect(boxes()).toHaveLength(4);
  });

  it('are as they were when the page of a node leads back: the failed nodes of a name in the List', async () => {
    failedRun('only');
    await open('/schedule/daily');
    await press(button('Failed 3'));
    await search('orders');
    await press(link('orders'));
    expect(address).toBe('/node/shop.marts.orders');

    await press(button('← Back to daily'));
    expect(nodes()).toEqual(['orders', 'orders_daily']);
    expect(searchBox().value).toBe('orders');
    expect(button('Failed 3')).toHaveClass('on');
  });

  it('follow the Back button of the browser from one run to another', async () => {
    failedRun('past');
    failedRun('newest');
    await open('/schedule/daily?search=refunds');
    await press(screen.getByRole('tab', { name: /Past runs/ }));
    await press(document.querySelectorAll<HTMLElement>('.run-row')[1]);
    await press(screen.getByRole('tab', { name: 'Run' }));
    await search('node_of');
    expect(nodes()).toEqual(['node_of_past']);

    await press(button('browser back'));
    await press(button('browser back'));
    await press(button('browser back'));
    expect(address).toBe('/schedule/daily?search=refunds');
    expect(searchBox().value).toBe('refunds');
    expect(nodes()).toEqual(['refunds']);
  });
});
