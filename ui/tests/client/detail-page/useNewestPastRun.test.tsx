// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useNewestPastRun } from '../../../src/client/detail-page/useNewestPastRun';
import { RunServer } from '../fixtures/run-server';

const SCHEDULE = 'single-node-run-ab12';

let server: RunServer;
beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  server = new RunServer();
  vi.stubGlobal('fetch', server.fetch);
});
afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers(); });

const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });

describe('useNewestPastRun', () => {
  it('keeps the newer answer when an older read lands after it', async () => {
    server.add('first', 'failed', { schedule: SCHEDULE });
    let landFirstRead = () => {};
    const held = new Promise<void>(resolve => { landFirstRead = resolve; });
    let reads = 0;
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      reads += 1;
      const isFirst = reads === 1;
      const answer = await server.fetch(input);
      if (isFirst) await held;
      return answer;
    });
    const { result } = renderHook(() => useNewestPastRun(SCHEDULE));
    server.add('rerun', 'succeeded', { schedule: SCHEDULE });
    await wait(5000);
    expect(result.current.newestPastRun?.run_id).toBe('rerun');

    landFirstRead();
    await wait(0);
    expect(result.current.newestPastRun?.run_id).toBe('rerun');
  });

  it('reads nothing without a schedule, and stops once it is given none', async () => {
    const { rerender } = renderHook((name: string | null) => useNewestPastRun(name), { initialProps: null as string | null });
    await wait(5000);
    expect(server.reads).toHaveLength(0);
    rerender(SCHEDULE);
    await wait(0);
    rerender(null);
    const reads = server.reads.length;
    expect(reads).toBe(1);
    await wait(10000);
    expect(server.reads).toHaveLength(reads);
  });
});
