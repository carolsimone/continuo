// @vitest-environment jsdom
import { describe, it, expect, afterEach, beforeEach, vi } from 'vitest';
import { render, screen, act } from '@testing-library/react';
import LiveOutputPanel from '../../../src/client/live-output/LiveOutputPanel';

// FakeSocket stands in for the browser's WebSocket: each one the panel opens
// is kept, with its URL, and the test delivers frames and closes it.
class FakeSocket {
  static opened: FakeSocket[] = [];
  onmessage: ((ev: { data: string }) => void) | null = null;
  onclose: (() => void) | null = null;
  closed = false;
  constructor(public url: string) {
    FakeSocket.opened.push(this);
  }
  deliver(frame: object) {
    act(() => this.onmessage?.({ data: JSON.stringify(frame) }));
  }
  drop() {
    act(() => this.onclose?.());
  }
  close() {
    this.closed = true;
  }
}

function printed(cursor: string, offset: number, text: string) {
  return { type: 'printed', cursor, container: 'dbt-job', offset, data: btoa(text) };
}

beforeEach(() => {
  FakeSocket.opened = [];
  vi.stubGlobal('WebSocket', FakeSocket);
  vi.useFakeTimers({ shouldAdvanceTime: true });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe('LiveOutputPanel', () => {
  it('shows each line as it arrives, and opens the socket again from the last cursor', async () => {
    render(<LiveOutputPanel taskId="t-1" attempt={2} />);
    expect(FakeSocket.opened).toHaveLength(1);
    const first = FakeSocket.opened[0];
    expect(first.url).toContain('/ws/attempt-output?task=t-1&attempt=2');
    expect(first.url).not.toContain('after=');
    expect(screen.getByText('Waiting for the attempt to start…')).toBeTruthy();

    first.deliver({ type: 'accepted', at: '2026-12-15T10:00:00.000Z' });
    first.deliver({ type: 'container_started', cursor: '1-1', container: 'dbt-job', at: '2026-12-15T10:00:01.000Z' });
    first.deliver(printed('1-2', 0, 'Running with dbt\n1 of 1 ST'));
    first.deliver(printed('1-3', 26, 'ART table model\n'));
    expect(screen.getByText('dbt-job')).toBeTruthy();
    expect(screen.getByText('running')).toBeTruthy();
    expect(document.querySelector('.live-output__text')?.textContent).toBe('Running with dbt\n1 of 1 START table model\n');

    first.drop();
    await act(async () => {
      vi.advanceTimersByTime(1000);
    });
    expect(FakeSocket.opened).toHaveLength(2);
    expect(FakeSocket.opened[1].url).toContain('after=1-3');
  });

  it('says since when the worker connection is down', () => {
    render(<LiveOutputPanel taskId="t-1" attempt={0} />);
    FakeSocket.opened[0].deliver({ type: 'connection', worker_id: 'w1', up: false, down_since: '2026-12-15T10:05:00.000Z' });
    expect(screen.getByText(/Connection to worker w1 down since/)).toBeTruthy();
    FakeSocket.opened[0].deliver({ type: 'connection', worker_id: 'w1', up: true, down_since: null });
    expect(screen.queryByText(/Connection to worker w1 down/)).toBeNull();
  });

  it('shows how a container and the attempt ended, and opens no socket after the end', async () => {
    render(<LiveOutputPanel taskId="t-1" attempt={0} />);
    const s = FakeSocket.opened[0];
    s.deliver({ type: 'container_started', cursor: '1-1', container: 'dbt-job', at: null });
    s.deliver({ type: 'container_ended', cursor: '1-2', container: 'dbt-job', exit_code: 1, reason: 'Error', at: null });
    s.deliver({ type: 'ended', status: 'failed' });
    expect(screen.getByText('exit 1 · Error')).toBeTruthy();
    expect(screen.getByText('failed')).toBeTruthy();
    s.drop();
    await act(async () => {
      vi.advanceTimersByTime(20000);
    });
    expect(FakeSocket.opened).toHaveLength(1);
  });

  it('asks again while execution-controller holds no such attempt yet', async () => {
    render(<LiveOutputPanel taskId="t-1" attempt={0} />);
    FakeSocket.opened[0].deliver({ type: 'error', code: 'not_found', message: 'no production attempt' });
    FakeSocket.opened[0].drop();
    expect(screen.getByText('Waiting for the attempt to start…')).toBeTruthy();
    await act(async () => {
      vi.advanceTimersByTime(2000);
    });
    expect(FakeSocket.opened).toHaveLength(2);
  });

  it('closes its socket when it leaves the page', () => {
    const { unmount } = render(<LiveOutputPanel taskId="t-1" attempt={0} />);
    unmount();
    expect(FakeSocket.opened[0].closed).toBe(true);
  });
});
