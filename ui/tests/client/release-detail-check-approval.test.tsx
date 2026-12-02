// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach } from 'vitest';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { MemoryRouter, Routes, Route } from 'react-router';
import ReleaseDetailPage from '../../src/client/ReleaseDetailPage';
import { AuthContext } from '../../src/client/auth/AuthContext';

// A rejected release whose one failed node has a fix waiting for a person to
// approve its release check.
const DETAIL = {
  release_id: 'rel_abc',
  status: 'rejected',
  round: 1,
  transitions: [{ to: 'rejected', at: '2026-12-02T10:00:00Z' }],
  validation_node_ids: null,
  reject_reason: 'node failed',
  failing_nodes: null,
  per_node_results: [
    { node_id: 'analytics.table_g', status: 'failed', duration_ms: 0, dbt_log_uri: null },
  ],
  image_tags: {},
};

function awaitingFix(extra: Record<string, unknown> = {}) {
  return {
    id: 'f1', release_id: 'rel_abc', node_id: 'analytics.table_g', round: 1, try: 1,
    status: 'awaiting_approval', confidence: 'high',
    rationale: 'Failed: `analytics.table_g`. The fix renames the column.',
    edits: [{ path: 'models/table_g.sql', content_uri: 's3://b/g.sql', diff_uri: 's3://b/g.diff', target_node_id: 'analytics.table_g' }],
    resolved_node_ids: ['analytics.table_g'],
    node_outcomes: { 'analytics.table_g': { status: 'awaiting_approval', reason: '', code: '' } },
    check_approval: null,
    ...extra,
  };
}

type Call = { url: string; init?: RequestInit };

// mockFetch answers the release, the fixes (read live from fixesRef), the
// diffs and the check approval POST, which answer() decides.
function mockFetch(fixesRef: { current: any[] }, calls: Call[], answer: () => { status: number; body: any }) {
  return vi.fn((url: any, init?: RequestInit) => {
    const u = String(url);
    calls.push({ url: u, init });
    if (u.endsWith('/check-approval')) {
      const { status, body } = answer();
      return Promise.resolve({ ok: status < 300, status, json: async () => body });
    }
    if (u.includes('/api/remediation/fixes')) {
      return Promise.resolve({ ok: true, json: async () => ({ fixes: fixesRef.current }) });
    }
    if (u.includes('/api/logs')) {
      return Promise.resolve({ ok: true, text: async () => '-select a\n+select b' });
    }
    if (u.includes('/release-checks')) {
      return Promise.resolve({ ok: true, json: async () => ({ checks: [] }) });
    }
    return Promise.resolve({ ok: true, json: async () => DETAIL });
  });
}

function renderAs(role: 'operator' | 'viewer') {
  return render(
    <AuthContext.Provider value={{ userId: 'alice', email: 'alice@example.com', name: 'Alice', role } as any}>
      <MemoryRouter initialEntries={['/releases/rel_abc']}>
        <Routes>
          <Route path="/releases/:id" element={<ReleaseDetailPage />} />
        </Routes>
      </MemoryRouter>
    </AuthContext.Provider>,
  );
}

afterEach(() => { vi.unstubAllGlobals(); vi.restoreAllMocks(); });

describe('ReleaseDetailPage — check approval', () => {
  it('shows the waiting draft, its diff and its rationale, with Run the check and Reject', async () => {
    const fixes = { current: [awaitingFix()] };
    vi.stubGlobal('fetch', mockFetch(fixes, [], () => ({ status: 200, body: {} })));
    const { container } = renderAs('operator');

    await waitFor(() => expect(screen.getByText('Approve the release check of this fix')).toBeInTheDocument());
    const card = container.querySelector('.check-approval')!;
    expect(card.textContent).toContain('analytics.table_g');
    expect(card.textContent).toContain('models/table_g.sql');
    expect(card.textContent).toContain('The fix renames the column.');
    await waitFor(() => expect(card.querySelector('.log-block')?.textContent).toContain('+select b'));
    expect(screen.getByRole('button', { name: 'Run the check' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Reject' })).toBeInTheDocument();
    expect(screen.getByText('Waiting for check approval')).toBeInTheDocument();
    expect(screen.queryByText(/Try again/)).toBeNull();
  });

  it('names only the nodes the drafts fix, not a node the try already handed over', async () => {
    const fixes = { current: [awaitingFix({
      resolved_node_ids: ['analytics.table_g', 'analytics.table_h'],
      node_outcomes: {
        'analytics.table_g': { status: 'awaiting_approval', reason: '', code: '' },
        'analytics.table_h': { status: 'skipped', reason: 'no remediation type matches this failure', code: 'no_type' },
      },
    })] };
    vi.stubGlobal('fetch', mockFetch(fixes, [], () => ({ status: 200, body: {} })));
    const { container } = renderAs('operator');

    await waitFor(() => expect(screen.getByText('Approve the release check of this fix')).toBeInTheDocument());
    const sub = container.querySelector('.check-approval .section-header__sub')!;
    expect(sub.textContent).toContain('analytics.table_g');
    expect(sub.textContent).not.toContain('analytics.table_h');
  });

  it.each([
    ['Run the check', 'run'],
    ['Reject', 'reject'],
  ])('%s sends the answer %s and reads the fixes again', async (button, answer) => {
    const fixes = { current: [awaitingFix()] };
    const calls: Call[] = [];
    vi.stubGlobal('fetch', mockFetch(fixes, calls, () => ({ status: 200, body: awaitingFix() })));
    renderAs('operator');
    await waitFor(() => expect(screen.getByRole('button', { name: button })).toBeInTheDocument());
    const listsBefore = calls.filter(c => c.url.includes('/api/remediation/fixes') && !c.init).length;

    fireEvent.click(screen.getByRole('button', { name: button }));

    await waitFor(() => expect(calls.some(c => c.url.endsWith('/check-approval'))).toBe(true));
    const post = calls.find(c => c.url.endsWith('/check-approval'))!;
    expect(post.url).toBe('/api/remediation/fixes/f1/check-approval');
    expect(post.init?.method).toBe('POST');
    expect(JSON.parse(String(post.init?.body))).toEqual({ answer });
    await waitFor(() => expect(
      calls.filter(c => c.url.includes('/api/remediation/fixes') && !c.init).length,
    ).toBeGreaterThan(listsBefore));
  });

  it('shows the server text of a refused answer', async () => {
    const fixes = { current: [awaitingFix()] };
    vi.stubGlobal('fetch', mockFetch(fixes, [], () => ({
      status: 409, body: { error: 'the check approval of this fix was answered already: bob chose reject' },
    })));
    renderAs('operator');
    await waitFor(() => expect(screen.getByRole('button', { name: 'Run the check' })).toBeInTheDocument());

    fireEvent.click(screen.getByRole('button', { name: 'Run the check' }));

    await waitFor(() => expect(screen.getByRole('alert').textContent)
      .toContain('the check approval of this fix was answered already: bob chose reject'));
  });

  it('hides the buttons once the answer is recorded, before the fixes are read again', async () => {
    const fixes = { current: [awaitingFix()] };
    vi.stubGlobal('fetch', mockFetch(fixes, [], () => ({
      status: 200,
      body: awaitingFix({ check_approval: { answer: 'CHECK_APPROVAL_ANSWER_RUN_CHECK', answered_by: 'alice', answered_at: '2026-12-02T10:05:00Z' } }),
    })));
    renderAs('operator');
    await waitFor(() => expect(screen.getByRole('button', { name: 'Run the check' })).toBeInTheDocument());

    fireEvent.click(screen.getByRole('button', { name: 'Run the check' }));

    await waitFor(() => expect(screen.getByText('alice chose Run the check. The release check starts in a moment.')).toBeInTheDocument());
    expect(screen.queryByRole('button', { name: 'Run the check' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Reject' })).toBeNull();
  });

  it('reads the fixes again after a refused answer, so a page another person answered catches up', async () => {
    const fixes = { current: [awaitingFix()] };
    const calls: Call[] = [];
    vi.stubGlobal('fetch', mockFetch(fixes, calls, () => {
      fixes.current = [awaitingFix({
        check_approval: { answer: 'CHECK_APPROVAL_ANSWER_REJECT', answered_by: 'bob', answered_at: '2026-12-02T10:05:00Z' },
      })];
      return { status: 409, body: { error: 'the check approval of this fix was answered already: bob chose reject' } };
    }));
    renderAs('operator');
    await waitFor(() => expect(screen.getByRole('button', { name: 'Run the check' })).toBeInTheDocument());

    fireEvent.click(screen.getByRole('button', { name: 'Run the check' }));

    await waitFor(() => expect(screen.getByText('bob chose Reject. The nodes go to their owners in a moment.')).toBeInTheDocument());
    expect(screen.queryByRole('button', { name: 'Run the check' })).toBeNull();
  });

  it('offers no buttons to a viewer', async () => {
    vi.stubGlobal('fetch', mockFetch({ current: [awaitingFix()] }, [], () => ({ status: 200, body: {} })));
    renderAs('viewer');

    await waitFor(() => expect(screen.getByText('Approve the release check of this fix')).toBeInTheDocument());
    expect(screen.queryByRole('button', { name: 'Run the check' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Reject' })).toBeNull();
    expect(screen.getByText('An operator answers this.')).toBeInTheDocument();
  });

  it('says who answered while agent-remediation has not acted yet', async () => {
    const answered = awaitingFix({
      check_approval: { answer: 'CHECK_APPROVAL_ANSWER_RUN_CHECK', answered_by: 'alice', answered_at: '2026-12-02T10:05:00Z' },
    });
    vi.stubGlobal('fetch', mockFetch({ current: [answered] }, [], () => ({ status: 200, body: {} })));
    renderAs('operator');

    await waitFor(() => expect(screen.getByText('alice chose Run the check. The release check starts in a moment.')).toBeInTheDocument());
    expect(screen.queryByRole('button', { name: 'Run the check' })).toBeNull();
  });

  it('explains a node a person rejected the check of', async () => {
    const rejected = awaitingFix({
      status: 'failed',
      node_outcomes: { 'analytics.table_g': { status: 'failed', reason: 'alice rejected the release check of the fix', code: 'check_rejected' } },
      check_approval: { answer: 'CHECK_APPROVAL_ANSWER_REJECT', answered_by: 'alice', answered_at: '2026-12-02T10:05:00Z' },
    });
    vi.stubGlobal('fetch', mockFetch({ current: [rejected] }, [], () => ({ status: 200, body: {} })));
    const { container } = renderAs('operator');

    await waitFor(() => expect(container.textContent).toContain(
      'A person rejected the release check of the fix, so the fix never ran. Fix it in the repository.'));
    expect(container.textContent).toContain('alice rejected the release check of the fix');
    expect(container.querySelector('.check-approval')).toBeNull();
  });
});
