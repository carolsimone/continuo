// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useRunRows } from '../../../src/client/detail-page/useRunRows';
import { useNodeHistory } from '../../../src/client/useNodeHistory';
import type { LiveTelemetry, RunSummary, TaskAttempt } from '../../../src/client/types';
import { anAttempt, EVERY_STAGE_KNOWN, IN_RUNTIME, LIVE_NUMBERS } from '../fixtures/attempt-telemetry';

// Only the interval is faked, and the reads run through act: waitFor polls
// through setInterval, so it cannot be used here.
const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });

const runAt = (id: string, status: string) => ({
  run_id: id, schedule_name: 's', status,
  created_at: null, started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
});
const tasksOf = (table: string, status = 'running') => ({
  total_count: 1,
  tasks: [{
    task_id: `t-${table}`, project_name: 'svc', schema_name: 'public', table_name: table,
    job_name: table, status, attempt: 0, max_retries: 0, created_at: null,
  }],
});
const attemptsOf = (taskId: string) => ({
  total_count: 1,
  attempts: [anAttempt({ task_id: taskId, job_name: taskId, status: 'running' })],
});

// Answers each request by its path, without the query string.
function stubFetch(handlers: Record<string, () => unknown>) {
  const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
    const handler = handlers[String(input).split('?')[0]];
    const body = handler ? await handler() : {};
    return { ok: true, status: 200, json: async () => body } as Response;
  });
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}
const callsTo = (fetchMock: ReturnType<typeof vi.fn>, path: string) =>
  fetchMock.mock.calls.filter((c) => String(c[0]).split('?')[0] === path).length;

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

describe('useRunRows', () => {
  beforeEach(() => { vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] }); });
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it('reads the rows of a run it knows to have ended once, and does not poll', async () => {
    const fetchMock = stubFetch({
      '/api/runs/r2/tasks': () => tasksOf('old_orders', 'failed'),
      '/api/runs/r2/attempts': () => attemptsOf('t-old_orders'),
    });
    const { result } = renderHook(() => useRunRows({
      runId: 'r2', hasEnded: true, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(0);
    expect(result.current.tasks.map((t) => t.table_name)).toEqual(['old_orders']);
    expect(result.current.attempts).toHaveLength(1);

    await advance(15000);
    expect(callsTo(fetchMock, '/api/runs/r2/tasks')).toBe(1);
    expect(callsTo(fetchMock, '/api/runs/r2/attempts')).toBe(1);
    expect(callsTo(fetchMock, '/api/runs/r2')).toBe(0);
  });

  it('polls only the status of a run whose rows are not asked for, until it is terminal', async () => {
    let status = 'running';
    const fetchMock = stubFetch({ '/api/runs/r1': () => runAt('r1', status) });
    const onRun = vi.fn<(runId: string, run: RunSummary) => void>();
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: true, onRun,
    }));
    await advance(0);
    await advance(5000);
    expect(callsTo(fetchMock, '/api/runs/r1')).toBe(2);

    status = 'succeeded';
    await advance(5000);
    expect(onRun.mock.calls.map((c) => c[1].status)).toEqual(['running', 'running', 'succeeded']);

    await advance(15000);
    expect(callsTo(fetchMock, '/api/runs/r1')).toBe(3);
    expect(callsTo(fetchMock, '/api/runs/r1/tasks')).toBe(0);
    expect(callsTo(fetchMock, '/api/runs/r1/attempts')).toBe(0);
    expect(result.current.tasks).toEqual([]);
    expect(result.current.readFailed).toBe(false);
  });

  it('reads nothing of a run it knows to have ended whose rows are not asked for', async () => {
    const fetchMock = stubFetch({});
    renderHook(() => useRunRows({ runId: 'r2', hasEnded: true, statusOnly: true, onRun: vi.fn() }));
    await advance(15000);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('polls the run every 5 s until it is terminal, then reads the rows once more', async () => {
    let status = 'running';
    const fetchMock = stubFetch({
      '/api/runs/r1': () => runAt('r1', status),
      '/api/runs/r1/tasks': () => tasksOf('orders', status),
      '/api/runs/r1/attempts': () => attemptsOf('t-orders'),
    });
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(0);
    expect(callsTo(fetchMock, '/api/runs/r1/tasks')).toBe(1);

    await advance(5000);
    expect(callsTo(fetchMock, '/api/runs/r1/tasks')).toBe(2);

    status = 'succeeded';
    await advance(5000);
    // The poll that sees the run end reads the rows, and the read after it
    // returns the rows the run ended with.
    expect(callsTo(fetchMock, '/api/runs/r1/tasks')).toBe(4);
    expect(result.current.tasks[0].status).toBe('succeeded');

    await advance(15000);
    expect(callsTo(fetchMock, '/api/runs/r1/tasks')).toBe(4);
  });

  it('calls onRun with each polled run status', async () => {
    let status = 'running';
    stubFetch({
      '/api/runs/r1': () => runAt('r1', status),
      '/api/runs/r1/tasks': () => tasksOf('orders'),
      '/api/runs/r1/attempts': () => attemptsOf('t-orders'),
    });
    const onRun = vi.fn<(runId: string, run: RunSummary) => void>();
    renderHook(() => useRunRows({ runId: 'r1', hasEnded: false, statusOnly: false, onRun }));
    await advance(0);
    status = 'failed';
    await advance(5000);

    expect(onRun.mock.calls.map((c) => c[1].status)).toEqual(['running', 'failed']);
  });

  it('ignores the rows of a run that is no longer shown', async () => {
    const firstTasks = deferred<unknown>();
    stubFetch({
      '/api/runs/r2/tasks': () => firstTasks.promise,
      '/api/runs/r2/attempts': () => attemptsOf('t-second'),
      '/api/runs/r3/tasks': () => tasksOf('third', 'failed'),
      '/api/runs/r3/attempts': () => attemptsOf('t-third'),
    });
    const { result, rerender } = renderHook(
      ({ runId }) => useRunRows({ runId, hasEnded: true, statusOnly: false, onRun: vi.fn() }),
      { initialProps: { runId: 'r2' } },
    );
    await advance(0);

    rerender({ runId: 'r3' });
    await advance(0);
    firstTasks.resolve(tasksOf('second', 'failed'));
    await advance(0);

    expect(result.current.tasks.map((t) => t.table_name)).toEqual(['third']);
    expect(result.current.attempts.map((a) => a.task_id)).toEqual(['t-third']);
  });

  it('has no rows from the first moment another run is shown', async () => {
    stubFetch({
      '/api/runs/r2/tasks': () => tasksOf('old_orders', 'failed'),
      '/api/runs/r2/attempts': () => attemptsOf('t-old_orders'),
      '/api/runs/r3/tasks': () => new Promise(() => {}),
    });
    const drawn: { runId: string; tasks: number; attempts: number; tasksRead: boolean }[] = [];
    const { rerender } = renderHook(({ runId }) => {
      const { tasks, attempts, tasksRead } = useRunRows({ runId, hasEnded: true, statusOnly: false, onRun: vi.fn() });
      drawn.push({ runId, tasks: tasks.length, attempts: attempts.length, tasksRead });
    }, { initialProps: { runId: 'r2' } });
    await advance(0);
    expect(drawn.at(-1)).toEqual({ runId: 'r2', tasks: 1, attempts: 1, tasksRead: true });

    rerender({ runId: 'r3' });
    await advance(0);
    const ofTheNext = drawn.filter(({ runId }) => runId === 'r3');
    expect(ofTheNext.length).toBeGreaterThan(0);
    for (const next of ofTheNext) expect(next).toEqual({ runId: 'r3', tasks: 0, attempts: 0, tasksRead: false });
  });

  it('reports that the tasks were read for a run that has none', async () => {
    stubFetch({
      '/api/runs/r1': () => runAt('r1', 'failed'),
      '/api/runs/r1/tasks': () => ({ total_count: 0, tasks: [] }),
      '/api/runs/r1/attempts': () => ({ total_count: 0, attempts: [] }),
    });
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    expect(result.current.tasksRead).toBe(false);
    await advance(0);
    expect(result.current.tasks).toEqual([]);
    expect(result.current.tasksRead).toBe(true);
  });
});

describe('useRunRows and the live numbers', () => {
  beforeEach(() => { vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] }); });
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  const LIVE = '/api/runs/r1/live-numbers';
  const running = (taskId: string, attempt = 0) => anAttempt({ task_id: taskId, attempt, status: 'running', telemetry: IN_RUNTIME });
  const told = (taskId: string, over: Partial<LiveTelemetry> = {}, attempt = 0) => ({ task_id: taskId, attempt, ...LIVE_NUMBERS, ...over });

  // The run r1, which goes on until a test says otherwise, with its attempts and what
  // /live-numbers answers, which a test changes between two polls.
  function serveRun(attempts: TaskAttempt[]) {
    const run = { status: 'running', attempts, live: [] as unknown[], liveAnswer: null as (() => unknown) | null };
    const fetchMock = stubFetch({
      '/api/runs/r1': () => runAt('r1', run.status),
      '/api/runs/r1/tasks': () => tasksOf('orders', run.status),
      '/api/runs/r1/attempts': () => ({ total_count: run.attempts.length, attempts: run.attempts }),
      [LIVE]: () => (run.liveAnswer ? run.liveAnswer() : { attempts: run.live }),
    });
    return { run, fetchMock };
  }
  const readRun = () => renderHook(() => useRunRows({ runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn() })).result;
  const memoryOf = (attempts: TaskAttempt[]) => attempts.map(a => a.telemetry?.live?.memory_bytes ?? null);

  it('gives each attempt that runs the numbers its pod told last, in one read for all of them', async () => {
    const { run, fetchMock } = serveRun([
      anAttempt({ task_id: 't1', status: 'failed', telemetry: EVERY_STAGE_KNOWN }), running('t1', 1), running('t2'), running('t3'),
    ]);
    run.live = [told('t1', { memory_bytes: 1 }, 1), told('t2', { memory_bytes: 2 })];
    const rows = readRun();
    await advance(0);
    expect(memoryOf(rows.current.attempts)).toEqual([null, 1, 2, null]);
    // The one that ended, and the one with no numbers yet, are as run-controller tells them.
    expect(rows.current.attempts[0]).toEqual(run.attempts[0]);
    expect(rows.current.attempts[3]).toEqual(run.attempts[3]);
    expect(callsTo(fetchMock, LIVE)).toBe(1);

    run.live = [told('t1', { memory_bytes: 11 }, 1), told('t2', { memory_bytes: 12 }), told('t3', { memory_bytes: 13 })];
    await advance(5000);
    expect(memoryOf(rows.current.attempts)).toEqual([null, 11, 12, 13]);
    expect(callsTo(fetchMock, LIVE)).toBe(2);
  });

  it('gives an attempt the same numbers as the page of its node does', async () => {
    const attempt = running('t1');
    const { run } = serveRun([attempt]);
    run.live = [told('t1')];
    const rows = readRun();
    await advance(0);

    stubFetch({ '/api/nodes/svc/public/orders/runs': () => ({ tasks: [{ task_id: 't1', task_status: 'running', attempts: [attempt] }] }) });
    const { result: node } = renderHook(() => useNodeHistory({ project: 'svc', schema: 'public', table: 'orders' }, 'run'));
    await advance(0);
    act(() => node.current.onNews({ taskId: 't1', attempt: 0, numbers: LIVE_NUMBERS, hasEnded: false }));
    const onNodePage = node.current.runs[0].attempts![0];

    expect(onNodePage.telemetry!.stages.map(({ stage }) => stage)).toContain('warehouse_time');
    expect(rows.current.attempts[0].telemetry!.stages).toEqual(onNodePage.telemetry!.stages);
    expect(rows.current.attempts[0].telemetry!.whole_milliseconds).toBe(onNodePage.telemetry!.whole_milliseconds);
  });

  it('keeps the last numbers of an attempt that an answer leaves out, until run-controller tells its end', async () => {
    const { run } = serveRun([running('t1'), running('t2')]);
    run.live = [told('t1', { memory_bytes: 1 }), told('t2', { memory_bytes: 2 })];
    const rows = readRun();
    await advance(0);
    run.live = [told('t2', { memory_bytes: 3 })];
    await advance(5000);
    expect(memoryOf(rows.current.attempts)).toEqual([1, 3]);

    const over = anAttempt({ task_id: 't1', telemetry: EVERY_STAGE_KNOWN });
    run.attempts = [over, running('t2')];
    await advance(5000);
    expect(rows.current.attempts[0]).toEqual(over);
  });

  it('keeps the newer numbers when an older answer comes after them', async () => {
    const { run } = serveRun([running('t1')]);
    const slow = deferred<unknown>();
    run.liveAnswer = () => slow.promise;
    const rows = readRun();
    await advance(0);
    run.liveAnswer = null;
    run.live = [told('t1', { memory_bytes: 2, at: '2026-12-26T06:09:15.000Z' })];
    await advance(5000);
    slow.resolve({ attempts: [told('t1', { memory_bytes: 1, at: '2026-12-26T06:09:10.000Z' })] });
    await advance(0);
    expect(memoryOf(rows.current.attempts)).toEqual([2]);
  });

  it('keeps the rows and the last numbers when the live numbers cannot be read, and says so until they can', async () => {
    const { run } = serveRun([running('t1')]);
    run.live = [told('t1', { memory_bytes: 1 })];
    const rows = readRun();
    await advance(0);
    expect(rows.current.liveReadFailed).toBe(false);

    run.liveAnswer = () => { throw new TypeError('Failed to fetch'); };
    run.attempts = [running('t1'), running('t2')];
    await advance(5000);
    // The rows and the status were read all the same.
    expect(rows.current).toMatchObject({ liveReadFailed: true, readFailed: false });
    expect(memoryOf(rows.current.attempts)).toEqual([1, null]);

    run.liveAnswer = null;
    await advance(5000);
    expect(rows.current.liveReadFailed).toBe(false);
  });

  it('says nothing of a read of live numbers that fails after a later one was answered', async () => {
    const { run } = serveRun([running('t1')]);
    const slow = deferred<unknown>();
    run.liveAnswer = async () => { await slow.promise; throw new TypeError('Failed to fetch'); };
    const rows = readRun();
    await advance(0);
    run.liveAnswer = null;
    run.live = [told('t1')];
    await advance(5000);
    slow.resolve(null);
    await advance(0);
    expect(rows.current.liveReadFailed).toBe(false);
  });

  it('reads the rows on time while the live numbers get no answer, and shows them once they do', async () => {
    const { run, fetchMock } = serveRun([running('t1')]);
    run.liveAnswer = () => new Promise(() => {});
    const rows = readRun();
    await advance(0);
    expect(rows.current.attempts).toHaveLength(1);
    await advance(5000);
    expect(callsTo(fetchMock, '/api/runs/r1/attempts')).toBe(2);
    run.liveAnswer = null;
    run.live = [told('t1', { memory_bytes: 1 })];
    await advance(5000);
    expect(memoryOf(rows.current.attempts)).toEqual([1]);
  });

  it('says nothing of a failed read of live numbers once the run has ended', async () => {
    const { run } = serveRun([running('t1')]);
    const slow = deferred<unknown>();
    run.liveAnswer = () => { throw new TypeError('Failed to fetch'); };
    const rows = readRun();
    await advance(0);
    expect(rows.current.liveReadFailed).toBe(true);
    run.liveAnswer = async () => { await slow.promise; throw new TypeError('Failed to fetch'); };
    run.status = 'succeeded';
    await advance(5000);
    expect(rows.current.liveReadFailed).toBe(false);
    slow.resolve(null);
    await advance(5000);
    expect(rows.current.liveReadFailed).toBe(false);
  });

  it('says nothing of a failed read of live numbers while the rows the run ended with are read', async () => {
    const lastRows = deferred<ReturnType<typeof tasksOf>>();
    let status = 'running';
    let taskReads = 0;
    stubFetch({
      '/api/runs/r1': () => runAt('r1', status),
      '/api/runs/r1/tasks': () => {
        taskReads += 1;
        return taskReads < 3 ? tasksOf('orders') : lastRows.promise;
      },
      '/api/runs/r1/attempts': () => attemptsOf('t-orders'),
      [LIVE]: () => { throw new TypeError('network down'); },
    });
    const { result } = renderHook(() => useRunRows({ runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn() }));
    await advance(0);
    expect(result.current.liveReadFailed).toBe(true);

    status = 'succeeded';
    await advance(5000);
    expect(result.current.tasks[0].status).toBe('running');
    expect(result.current.liveReadFailed).toBe(false);

    lastRows.resolve(tasksOf('orders', 'succeeded'));
    await advance(0);
    expect(result.current.tasks[0].status).toBe('succeeded');
    expect(result.current.liveReadFailed).toBe(false);
  });

  it('asks for no live numbers once the run has ended, nor for a run whose rows are not asked for', async () => {
    const { run, fetchMock } = serveRun([running('t1')]);
    readRun();
    await advance(0);
    run.status = 'succeeded';
    await advance(5000);
    const read = callsTo(fetchMock, LIVE);
    expect(read).toBe(2); // the poll that sees the run end asks alongside the run's status
    renderHook(() => useRunRows({ runId: 'r1', hasEnded: true, statusOnly: false, onRun: vi.fn() }));
    run.status = 'running';
    renderHook(() => useRunRows({ runId: 'r1', hasEnded: false, statusOnly: true, onRun: vi.fn() }));
    await advance(15000);
    expect(callsTo(fetchMock, LIVE)).toBe(read);
  });

  it('gives the same attempts until a read tells something else', async () => {
    const { run } = serveRun([running('t1')]);
    run.live = [told('t1')];
    const { result, rerender } = renderHook(() => useRunRows({ runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn() }));
    await advance(0);
    const before = result.current.attempts;
    rerender();
    expect(result.current.attempts).toBe(before);
  });
});

describe('useRunRows when a read fails', () => {
  beforeEach(() => { vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] }); });
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  const ok = (body: unknown) => new Response(JSON.stringify(body), { status: 200 });
  // What the ui server answers when run-controller cannot be reached.
  const backendDown = () => new Response(JSON.stringify({ error: '14 UNAVAILABLE' }), { status: 500 });
  // What the ingress answers when no ui pod can take the request.
  const badGateway = () => new Response('Bad Gateway', { status: 502 });

  // Answers each path from the handlers, or with `failure` while one is set.
  function stubBackend(handlers: Record<string, () => unknown>, failure: () => Response | null) {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const failed = failure();
      if (failed) return failed;
      const handler = handlers[String(input).split('?')[0]];
      return ok(handler ? handler() : {});
    });
    vi.stubGlobal('fetch', fetchMock);
    return fetchMock;
  }

  const latestRun = (status: () => string = () => 'running') => ({
    '/api/runs/r1': () => runAt('r1', status()),
    '/api/runs/r1/tasks': () => tasksOf('orders', status()),
    '/api/runs/r1/attempts': () => attemptsOf('t-orders'),
  });

  it('keeps the rows and the status of the last good read while polls fail, then picks up again', async () => {
    let down = false;
    stubBackend(latestRun(), () => (down ? backendDown() : null));
    const onRun = vi.fn<(runId: string, run: RunSummary) => void>();
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun,
    }));
    await advance(0);
    expect(result.current.tasks).toHaveLength(1);
    expect(result.current.readFailed).toBe(false);

    down = true;
    await advance(5000);
    expect(result.current.tasks).toHaveLength(1);
    expect(result.current.attempts).toHaveLength(1);
    expect(result.current.readFailed).toBe(true);
    // An error body is not a run: only real statuses reach the page.
    expect(onRun.mock.calls.map((c) => c[1].status)).toEqual(['running']);

    down = false;
    await advance(5000);
    expect(result.current.readFailed).toBe(false);
    expect(onRun.mock.calls.map((c) => c[1].status)).toEqual(['running', 'running']);
  });

  it.each([
    ['a backend error', backendDown],
    ['a non-JSON answer', badGateway],
    ['a rejected request', () => { throw new TypeError('Failed to fetch'); }],
  ])('keeps polling after %s on the first read, and recovers', async (_name, fail) => {
    let down = true;
    const fetchMock = stubBackend(latestRun(), () => (down ? fail() : null));
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(0);
    expect(result.current.tasks).toEqual([]);
    expect(result.current.tasksRead).toBe(false);
    expect(result.current.readFailed).toBe(true);

    down = false;
    await advance(5000);
    expect(result.current.tasks).toHaveLength(1);
    expect(result.current.tasksRead).toBe(true);
    expect(result.current.readFailed).toBe(false);

    // The run is still running, so the page goes on polling it.
    const before = callsTo(fetchMock, '/api/runs/r1/tasks');
    await advance(5000);
    expect(callsTo(fetchMock, '/api/runs/r1/tasks')).toBe(before + 1);
  });

  it('reads the rows again when the run ended but the rows read failed on arrival', async () => {
    let rowsDown = true;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input).split('?')[0];
      if (path === '/api/runs/r1') return ok(runAt('r1', 'succeeded'));
      if (rowsDown) return backendDown();
      return ok(path.endsWith('/tasks') ? tasksOf('orders', 'succeeded') : attemptsOf('t-orders'));
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(0);
    expect(result.current.readFailed).toBe(true);

    rowsDown = false;
    await advance(5000);
    expect(result.current.tasks.map((t) => t.status)).toEqual(['succeeded']);
    expect(result.current.readFailed).toBe(false);

    const before = fetchMock.mock.calls.length;
    await advance(15000);
    expect(fetchMock.mock.calls.length).toBe(before);
  });

  it('reads the rows the run ended with until a read lands', async () => {
    let status = 'running';
    let rowsDown = false;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input).split('?')[0];
      if (path === '/api/runs/r1') return ok(runAt('r1', status));
      if (rowsDown) return backendDown();
      return ok(path.endsWith('/tasks') ? tasksOf('orders', status) : attemptsOf('t-orders'));
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(0);
    expect(result.current.tasks[0].status).toBe('running');

    status = 'succeeded';
    rowsDown = true;
    await advance(5000);
    expect(result.current.tasks[0].status).toBe('running');
    expect(result.current.readFailed).toBe(true);

    rowsDown = false;
    await advance(5000);
    expect(result.current.tasks[0].status).toBe('succeeded');
    expect(result.current.readFailed).toBe(false);

    const before = fetchMock.mock.calls.length;
    await advance(15000);
    expect(fetchMock.mock.calls.length).toBe(before);
  });

  it('ignores a status that lands after the poll that saw the run end', async () => {
    const slowStatus = deferred<Response>();
    let statusReads = 0;
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input).split('?')[0];
      if (path === '/api/runs/r1') {
        statusReads += 1;
        if (statusReads === 1) return ok(runAt('r1', 'running'));
        if (statusReads === 2) return slowStatus.promise;
        return ok(runAt('r1', 'succeeded'));
      }
      return ok(path.endsWith('/tasks') ? tasksOf('orders', 'running') : attemptsOf('t-orders'));
    }));
    const onRun = vi.fn<(runId: string, run: RunSummary) => void>();
    renderHook(() => useRunRows({ runId: 'r1', hasEnded: false, statusOnly: false, onRun }));
    await advance(10000);
    expect(onRun.mock.calls.at(-1)?.[1].status).toBe('succeeded');

    slowStatus.resolve(ok(runAt('r1', 'running')));
    await advance(0);
    expect(onRun.mock.calls.at(-1)?.[1].status).toBe('succeeded');
  });

  it('ignores rows that land after the rows the run ended with, and stays settled', async () => {
    const slowTasks = deferred<Response>();
    let status = 'running';
    let taskReads = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input).split('?')[0];
      if (path === '/api/runs/r1') return ok(runAt('r1', status));
      if (path.endsWith('/attempts')) return ok(attemptsOf('t-orders'));
      if (path.endsWith('/live-numbers')) return ok({ attempts: [] });
      taskReads += 1;
      if (taskReads === 2) return slowTasks.promise;
      return ok(tasksOf('orders', status));
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(5000);

    status = 'succeeded';
    await advance(5000);
    expect(result.current.tasks[0].status).toBe('succeeded');

    slowTasks.resolve(ok(tasksOf('orders', 'running')));
    await advance(0);
    expect(result.current.tasks[0].status).toBe('succeeded');
    expect(result.current.readFailed).toBe(false);

    const before = fetchMock.mock.calls.length;
    await advance(15000);
    expect(fetchMock.mock.calls.length).toBe(before);
  });

  it('stays settled when a poll in flight fails after the run\'s last read landed', async () => {
    const slowTasks = deferred<Response>();
    let status = 'running';
    let taskReads = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input).split('?')[0];
      if (path === '/api/runs/r1') return ok(runAt('r1', status));
      if (path.endsWith('/attempts')) return ok(attemptsOf('t-orders'));
      if (path.endsWith('/live-numbers')) return ok({ attempts: [] });
      taskReads += 1;
      if (taskReads === 2) return slowTasks.promise;
      return ok(tasksOf('orders', status));
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useRunRows({
      runId: 'r1', hasEnded: false, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(5000);

    status = 'succeeded';
    await advance(5000);
    expect(result.current.readFailed).toBe(false);

    slowTasks.resolve(backendDown());
    await advance(0);
    expect(result.current.readFailed).toBe(false);

    const before = fetchMock.mock.calls.length;
    await advance(15000);
    expect(fetchMock.mock.calls.length).toBe(before);
  });

  it('reads the rows of a run that had ended again until a read lands, then stops', async () => {
    let down = true;
    const fetchMock = stubBackend({
      '/api/runs/r2/tasks': () => tasksOf('old_orders', 'failed'),
      '/api/runs/r2/attempts': () => attemptsOf('t-old_orders'),
    }, () => (down ? backendDown() : null));
    const { result } = renderHook(() => useRunRows({
      runId: 'r2', hasEnded: true, statusOnly: false, onRun: vi.fn(),
    }));
    await advance(0);
    expect(result.current.tasks).toEqual([]);
    expect(result.current.readFailed).toBe(true);

    down = false;
    await advance(5000);
    expect(result.current.tasks.map((t) => t.table_name)).toEqual(['old_orders']);
    expect(result.current.readFailed).toBe(false);

    const before = callsTo(fetchMock, '/api/runs/r2/tasks');
    await advance(15000);
    expect(callsTo(fetchMock, '/api/runs/r2/tasks')).toBe(before);
    expect(callsTo(fetchMock, '/api/runs/r2')).toBe(0);
  });

  it.each([404, 400])('tells that run-controller has no such run when it answers %i, and reads it no more', async (status) => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => (
      String(input) === '/api/runs/gone' ? new Response('{}', { status }) : ok({})
    ));
    vi.stubGlobal('fetch', fetchMock);
    const { result, rerender } = renderHook(
      ({ runId }) => useRunRows({ runId, hasEnded: false, statusOnly: false, onRun: vi.fn() }),
      { initialProps: { runId: 'gone' } },
    );
    await advance(0);
    expect(result.current.isUnknown).toBe(true);
    expect(result.current.readFailed).toBe(false);
    const reads = fetchMock.mock.calls.length;
    await advance(15000);
    expect(fetchMock.mock.calls.length).toBe(reads);

    rerender({ runId: 'r1' });
    expect(result.current.isUnknown).toBe(false);
  });

  it('tells of no failing read once run-controller has said that it has no such run', async () => {
    const answers = [500, 404];
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => (
      String(input) === '/api/runs/gone' ? new Response('{}', { status: answers.shift() }) : ok({})
    )));
    const { result } = renderHook(() => useRunRows({ runId: 'gone', hasEnded: false, statusOnly: false, onRun: vi.fn() }));
    await advance(0);
    expect(result.current.readFailed).toBe(true);
    await advance(5000);
    expect(result.current).toMatchObject({ isUnknown: true, readFailed: false });
  });

  it('stops retrying the previous run when another is chosen', async () => {
    const fetchMock = stubBackend({
      '/api/runs/r3/tasks': () => tasksOf('third', 'failed'),
      '/api/runs/r3/attempts': () => attemptsOf('t-third'),
    }, () => null);
    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      const path = String(input).split('?')[0];
      if (path.startsWith('/api/runs/r2')) return backendDown();
      return ok(path.endsWith('/tasks') ? tasksOf('third', 'failed') : attemptsOf('t-third'));
    });
    const { result, rerender } = renderHook(
      ({ runId }) => useRunRows({ runId, hasEnded: true, statusOnly: false, onRun: vi.fn() }),
      { initialProps: { runId: 'r2' } },
    );
    await advance(0);
    expect(result.current.readFailed).toBe(true);

    rerender({ runId: 'r3' });
    await advance(0);
    expect(result.current.readFailed).toBe(false);

    const before = callsTo(fetchMock, '/api/runs/r2/tasks');
    await advance(15000);
    expect(callsTo(fetchMock, '/api/runs/r2/tasks')).toBe(before);
  });
});
