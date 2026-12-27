// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useRunGraphs } from '../../../src/client/detail-page/useRunGraphs';

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });

const ok = (body: unknown) => new Response(JSON.stringify(body), { status: 200 });
const backendDown = () => new Response(JSON.stringify({ error: '14 UNAVAILABLE' }), { status: 500 });
const graphOf = (run: string) => ({ nodes: [], edges: [], run_promotion_seq: 1, latest_promotion_seq: 1, run });

type Runs = { shown: string | null; newest: string | null | undefined };

describe('useRunGraphs', () => {
  beforeEach(() => { vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] }); });
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  function serve(answer = async (input: RequestInfo | URL) => ok(graphOf(String(input).split('/')[3]))) {
    const fetchMock = vi.fn(answer);
    vi.stubGlobal('fetch', fetchMock);
    return () => fetchMock.mock.calls.map(([url]) => String(url));
  }
  const graphs = (initialProps: Runs) => renderHook(({ shown, newest }: Runs) => useRunGraphs(shown, newest), { initialProps });

  it('reads nothing while no run is known', async () => {
    const reads = serve();
    const { result } = graphs({ shown: null, newest: undefined });
    await advance(0);
    expect(reads()).toEqual([]);
    expect(result.current.graphOf(null)).toBeNull();
    expect(result.current.readFailed).toBe(false);
  });

  it('has no graph for another run while that one is read, and has each at once when the page comes back', async () => {
    const reads = serve();
    const { result, rerender } = graphs({ shown: 'r1', newest: 'r1' });
    await advance(0);
    expect(result.current.graphOf('r1')).toMatchObject({ run: 'r1' });

    rerender({ shown: 'r2', newest: 'r1' });
    expect(result.current.graphOf('r2')).toBeNull();
    await advance(0);
    expect(result.current.graphOf('r2')).toMatchObject({ run: 'r2' });

    rerender({ shown: 'r1', newest: 'r1' });
    expect(result.current.graphOf('r1')).toMatchObject({ run: 'r1' });
    await advance(0);
    expect(reads()).toEqual(['/api/runs/r1/graph', '/api/runs/r2/graph']);
  });

  it('never keeps an error body as the graph, and reads again until one lands', async () => {
    let down = true;
    serve(async () => (down ? backendDown() : ok(graphOf('r1'))));
    const { result } = graphs({ shown: 'r1', newest: 'r2' });
    await advance(0);
    expect(result.current.graphOf('r1')).toBeNull();
    expect(result.current.readFailed).toBe(true);

    down = false;
    await advance(5000);
    expect(result.current.graphOf('r1')).toMatchObject({ run: 'r1' });
    expect(result.current.readFailed).toBe(false);
  });
});
