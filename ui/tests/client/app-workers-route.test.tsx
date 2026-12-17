// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen } from '@testing-library/react';
import App from '../../src/client/App';

describe('App routes', () => {
  beforeEach(() => { window.history.replaceState({}, '', '/workers'); });
  afterEach(() => { vi.unstubAllGlobals(); vi.restoreAllMocks(); window.history.replaceState({}, '', '/'); });

  it('serves the workers page at /workers', async () => {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      const body = url.includes('/auth/me')
        ? { userId: 'i|o', email: 'o@c.com', name: 'O', role: 'operator' }
        : url.includes('/api/workers')
          ? { workers: [{ tenant_id: 'default', worker_id: 'worker', connected: true, from_address: '', version: '',
              clock_offset_seconds: null, held_by_instance: '', ready: true, failed_check: '', takeovers: 0,
              connected_since: null, disconnected_since: null, renewed_at: null, checks: [] }], read_at: null }
          : { chatBridgeEnabled: false };
      return new Response(JSON.stringify(body), { status: 200 });
    }));
    render(<App />);
    expect(await screen.findByText('worker')).toBeInTheDocument();
    expect(screen.getByText('Workers', { selector: '.detail-page-title' })).toBeInTheDocument();
  });
});
