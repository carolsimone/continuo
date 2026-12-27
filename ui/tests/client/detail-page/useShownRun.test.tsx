// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useShownRun } from '../../../src/client/detail-page/useShownRun';
import { RunServer } from '../fixtures/run-server';

type Props = Omit<Parameters<typeof useShownRun>[0], 'name' | 'mode'>;

let server: RunServer;
beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  server = new RunServer();
  vi.stubGlobal('fetch', server.fetch);
});
afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers(); });

const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });

async function show(initialProps: Props) {
  const hook = renderHook((props: Props) => useShownRun({ ...props, name: 'daily', mode: 'run' }), { initialProps });
  await wait(0);
  await wait(0);
  return hook;
}

describe('useShownRun', () => {
  it.each<[string, Props, { shown: string | null | undefined; newest: string | null | undefined; isPast: boolean }]>([
    ['the newest run while the address names none', { namedRunId: null, lastRunId: 'b' }, { shown: 'b', newest: 'b', isPast: false }],
    ['no run while the list is read', { namedRunId: null, lastRunId: undefined }, { shown: undefined, newest: undefined, isPast: false }],
    ['the newest past run when the list names none', { namedRunId: null, lastRunId: null }, { shown: 'b', newest: 'b', isPast: false }],
    ['the named run as a past one', { namedRunId: 'a', lastRunId: 'b' }, { shown: 'a', newest: 'b', isPast: true }],
    ['the named run as the newest', { namedRunId: 'b', lastRunId: 'b' }, { shown: 'b', newest: 'b', isPast: false }],
    ['the named run as the newest while the list is read', { namedRunId: 'a', lastRunId: undefined }, { shown: 'a', newest: 'a', isPast: false }],
    ['the named run as a past one when the list names none', { namedRunId: 'a', lastRunId: null }, { shown: 'a', newest: 'b', isPast: true }],
    ['the named run as the newest past one when the list names none', { namedRunId: 'b', lastRunId: null }, { shown: 'b', newest: 'b', isPast: false }],
  ])('shows %s', async (_what, props, { shown, newest, isPast }) => {
    server.add('a', 'succeeded');
    server.add('b', 'succeeded');
    const { result } = await show(props);
    expect([result.current.shown.id, result.current.newest.id, result.current.isPast]).toEqual([shown, newest, isPast]);
    expect(result.current.shown.run?.run_id).toBe(shown ?? undefined);
    expect(result.current.newest.run?.run_id).toBe(newest ?? undefined);
  });

  it('shows no run of a schedule that never ran, once its past runs are read', async () => {
    const { result } = renderHook(() => useShownRun({ name: 'daily', namedRunId: null, lastRunId: null, mode: 'run' }));
    expect(result.current.shown.id).toBeUndefined();
    await wait(0);
    expect([result.current.shown.id, result.current.newest.id, result.current.isPast]).toEqual([null, null, false]);
  });

  it('counts a named run as the newest until its own read tells when it was created', async () => {
    server.add('a', 'succeeded');
    server.add('b', 'succeeded');
    let answerRun = () => {};
    const runRead = new Promise<void>(resolve => { answerRun = resolve; });
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      if (String(input) === '/api/runs/a') await runRead;
      return server.fetch(input);
    });
    const { result } = await show({ namedRunId: 'a', lastRunId: null });
    expect(result.current.pastRuns.runs).toHaveLength(2);
    expect([result.current.newest.id, result.current.isPast]).toEqual(['a', false]);

    answerRun();
    await wait(0);
    expect([result.current.newest.id, result.current.isPast]).toEqual(['b', true]);
  });

  it('keeps what it shows of the named run, and reads none of it again, when the list names another run', async () => {
    server.add('a', 'succeeded');
    server.add('b', 'running');
    const { result, rerender } = await show({ namedRunId: 'a', lastRunId: undefined });
    const { tasks, shown } = result.current;
    expect(tasks).toHaveLength(1);
    server.reads = [];

    rerender({ namedRunId: 'a', lastRunId: 'b' });
    expect(result.current.tasks).toBe(tasks);
    expect(result.current.shown).toEqual(shown);
    await wait(0);
    expect(server.reads.sort()).toEqual(['/api/runs/b', '/api/runs/b/graph']);
    expect(result.current.newest.run?.status).toBe('running');
  });

  it('never takes the end of a run back when a read from before it lands late', async () => {
    server.add('a', 'running');
    const { result } = await show({ namedRunId: null, lastRunId: 'a' });
    const runningRun = result.current.shown.run!;
    act(() => result.current.keepRun({ ...runningRun, status: 'succeeded' }));
    act(() => result.current.keepRun(runningRun));
    expect(result.current.shown.run?.status).toBe('succeeded');
  });

  it('tells that Past runs may have changed when the newest run ends or another is the newest, and not before it is known', async () => {
    server.add('a', 'succeeded');
    server.add('b', 'running');
    const { result, rerender } = await show({ namedRunId: 'a', lastRunId: undefined });
    rerender({ namedRunId: 'a', lastRunId: 'b' });
    await wait(0);
    rerender({ namedRunId: null, lastRunId: 'b' });
    await wait(0);
    expect(result.current.pastRunsVersion).toBe(0);

    server.end('b');
    await wait(5000);
    expect(result.current.pastRunsVersion).toBe(1);

    server.add('c', 'running');
    rerender({ namedRunId: null, lastRunId: 'c' });
    await wait(0);
    expect(result.current.pastRunsVersion).toBe(2);
  });
});
