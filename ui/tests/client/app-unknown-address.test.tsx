// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import App from '../../src/client/App';

const NO_PAGE = 'This page does not exist.';

function answer(url: string): object {
  if (url === '/auth/me') return { userId: 'u', email: 'a@x', name: 'A', role: 'viewer' };
  if (url === '/api/workers') return { workers: [], read_at: null };
  if (url === '/api/features') return { chatBridgeEnabled: false, maintenance: false };
  return { schedules: [] };
}

function open(address: string) {
  window.history.replaceState(null, '', address);
  return render(<App />);
}

beforeEach(() => {
  vi.stubGlobal('fetch', async (input: RequestInfo | URL) => new Response(JSON.stringify(answer(String(input)))));
});
afterEach(() => {
  vi.unstubAllGlobals();
  window.history.replaceState(null, '', '/');
});

describe('App at an address no page has', () => {
  it('says so, names the address and leads to the dashboard', async () => {
    open('/topology');
    expect(await screen.findByText(NO_PAGE)).toBeInTheDocument();
    expect(screen.getByText('/topology')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('link', { name: 'Go to the dashboard' }));
    expect(window.location.pathname).toBe('/');
    expect(await screen.findByRole('tab', { name: /^Runs/ })).toBeInTheDocument();
    expect(screen.queryByText(NO_PAGE)).toBeNull();
  });

  it('says so for an address below a page too', async () => {
    open('/workers/default');
    expect(await screen.findByText(NO_PAGE)).toBeInTheDocument();
    expect(screen.getByText('/workers/default')).toBeInTheDocument();
  });
});

it('shows the page of an address that has one, without the message', async () => {
  open('/workers');
  expect(await screen.findByText('No worker has connected yet.')).toBeInTheDocument();
  expect(screen.queryByText(NO_PAGE)).toBeNull();
});
