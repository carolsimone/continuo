// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, within } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router';
import DetailPage from '../../../src/client/DetailPage';
import { RunServer } from '../fixtures/run-server';
import { LIVE_NUMBERS } from '../fixtures/attempt-telemetry';

let server: RunServer;
beforeEach(() => {
  // Only the interval is faked: the page polls through it, and the reads run on microtasks.
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  server = new RunServer();
  vi.stubGlobal('fetch', server.fetch);
});
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); });

const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
const settle = async () => { for (let i = 0; i < 5; i += 1) await wait(0); };
const nextPoll = async () => { await wait(5000); await settle(); };

async function openRunPage() {
  render(
    <MemoryRouter initialEntries={['/schedule/daily']}>
      <Routes><Route path="/schedule/:name" element={<DetailPage />} /></Routes>
    </MemoryRouter>,
  );
  await settle();
}

const rowOf = (node: string) => screen.getByText(node).closest('tr')!;
const barOf = (node: string) => within(rowOf(node)).getByRole('img').getAttribute('aria-label');
const nodeTime = () => ({
  whole: document.querySelector('.node-time__what')!.textContent,
  systems: Array.from(document.querySelectorAll('.node-time .system-name'), system => system.textContent),
});
const cardOf = (node: string) => within(rowOf(node).nextElementSibling as HTMLElement);

// The page of a run where the node orders runs, on its second attempt's stages: continuo 90ms,
// Kubernetes 8.910s and 12 seconds of its runtime, of which its pod told 14.
describe('the run page while a node runs', () => {
  beforeEach(() => server.add('run-1', 'running', { tasks: [{ node: 'orders', status: 'running' }] }));

  it("splits the node's time into its runtime and the warehouse, and the run's node time too", async () => {
    await openRunPage();
    expect(barOf('orders')).toBe('continuo 90ms; Kubernetes 8.910s; dbt 3.949s; warehouse 10.051s so far');
    expect(nodeTime()).toEqual({
      whole: 'Node time 23s so far',
      systems: ['continuo 0.4% · 0.1s', 'Kubernetes 39% · 9s', 'runtime 17% · 4s', 'warehouse 44% · 10s'],
    });

    fireEvent.click(rowOf('orders'));
    expect(cardOf('orders').getByText('dbt start').closest('tr')).toHaveTextContent('3.100s');
    expect(cardOf('orders').getByText('warehouse time').closest('tr')).toHaveTextContent('10.051s');
    expect(cardOf('orders').getByText('dbt work').closest('tr')).toHaveTextContent('849ms');
  });

  it('says "no breakdown yet" until its pod tells how the time splits', async () => {
    server.live = null;
    await openRunPage();
    expect(barOf('orders')).toContain('dbt (no breakdown yet) 12.000s');
    expect(nodeTime()).toEqual({
      whole: 'Node time 21s so far',
      systems: ['continuo 0.4% · 0.1s', 'Kubernetes 42% · 9s', 'runtime (no breakdown yet) 57% · 12s', 'warehouse no breakdown yet'],
    });

    server.live = LIVE_NUMBERS;
    await nextPoll();
    expect(barOf('orders')).toContain('dbt 3.949s; warehouse 10.051s');
    expect(nodeTime().systems).toContain('warehouse 44% · 10s');
  });

  it('shows the rows, and that something cannot be read, while execution-controller does not answer', async () => {
    let answerTasks = () => {};
    const tasksRead = new Promise<void>((resolve) => { answerTasks = resolve; });
    vi.stubGlobal('fetch', async (input: string) => {
      if (input.endsWith('/live-numbers')) return new Response('{"error":"14 UNAVAILABLE"}', { status: 500 });
      if (input.includes('/tasks')) await tasksRead;
      return server.fetch(input);
    });
    await openRunPage();
    // The run is still loading: a failed read of its live numbers does not make it unavailable.
    expect(screen.getByText('Loading run…')).toBeInTheDocument();

    answerTasks();
    await settle();
    expect(barOf('orders')).toContain('dbt (no breakdown yet) 12.000s');
    expect(screen.getByRole('status')).toHaveTextContent("Can't read the latest data from the server.");
  });
});
