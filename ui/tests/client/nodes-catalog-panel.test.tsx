// @vitest-environment jsdom
import { useEffect } from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, fireEvent, act, within } from '@testing-library/react';
import userEvent, { type UserEvent } from '@testing-library/user-event';
import { MemoryRouter, Routes, Route, useLocation, useParams } from 'react-router';
import NodesCatalogPanel from '../../src/client/NodesCatalogPanel';

const page = {
  total_count: 2,
  nodes: [
    { project_name: 'service-1', schema_name: 'an', table_name: 'fct_orders',
      task_count: 51, success_rate_pct: 82, median_duration_sec: 34, p95_duration_sec: 69,
      last_status: 'failed', last_run_at: '2026-06-08T11:48:00Z', node_type: 'dbt-model', dormant: false },
    { project_name: 'service-2', schema_name: 'an', table_name: 'dim_products',
      task_count: 40, success_rate_pct: 91, median_duration_sec: 11, p95_duration_sec: 28,
      last_status: 'succeeded', last_run_at: '2026-06-08T09:00:00Z', node_type: 'dbt-model', dormant: false },
  ],
};

// withLookups answers the name and project lookups the panel reads beside
// its pages with names and projects, and hands every other read to pages, so
// a test's own page mock sees only the page reads.
function withLookups(pages: (url: string) => Promise<any>, names: string[] = [], projects: string[] = []) {
  return (url: any) => {
    const u = String(url);
    if (u.includes('/api/nodes/names')) return Promise.resolve({ ok: true, json: async () => ({ names }) });
    if (u.includes('/api/nodes/projects')) return Promise.resolve({ ok: true, json: async () => ({ projects }) });
    return pages(u);
  };
}

const fetchMock = vi.fn();
beforeEach(() => {
  fetchMock.mockReset();
  fetchMock.mockImplementation(withLookups(
    () => Promise.resolve({ ok: true, json: async () => page }),
    ['dim_products', 'fct_orders', 'rpt_revenue'],
    ['service-1', 'service-2', 'service-3'],
  ));
  vi.stubGlobal('fetch', fetchMock);
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe('NodesCatalogPanel', () => {
  it('renders rows from /api/nodes with node identity', async () => {
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    expect(await screen.findByText('fct_orders')).toBeInTheDocument();
    expect(screen.getByText('dim_products')).toBeInTheDocument();
    expect(screen.getByText(/service-1 · an/)).toBeInTheDocument();
  });

  it('shows each node\'s median duration and p95', async () => {
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    const row = (await screen.findByText('fct_orders')).closest('tr')!;
    expect(screen.getByRole('columnheader', { name: 'Median / p95' })).toBeInTheDocument();
    expect(row).toHaveTextContent('34s / 1m 9s');
    expect(screen.getByText('dim_products').closest('tr')).toHaveTextContent('11s / 28s');
  });

  it('offers the complete distinct-name list as datalist options (independent of the paged catalog)', async () => {
    const { container } = render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    await screen.findByText('fct_orders');
    const opts = Array.from(container.querySelectorAll('#node-name-options option'))
      .map(o => (o as HTMLOptionElement).value);
    expect(opts).toContain('fct_orders');
    expect(opts).toContain('dim_products');
    expect(opts).toContain('rpt_revenue'); // from /names, NOT present in the catalog page
  });

  it('offers every project of /api/nodes/projects in the Project filter, and keeps them once one is chosen', async () => {
    const { container } = render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    await screen.findByText('fct_orders');
    const options = () => Array.from(container.querySelectorAll('#node-project option'))
      .map(o => (o as HTMLOptionElement).value);
    // service-3 has no row on the page: its nodes never ran.
    await vi.waitFor(() => expect(options()).toEqual(['', 'service-1', 'service-2', 'service-3']));

    fireEvent.change(screen.getByLabelText('Project'), { target: { value: 'service-3' } });
    await vi.waitFor(() => expect(fetchMock.mock.calls.map(([u]) => String(u)))
      .toContain('/api/nodes?operation=run&project=service-3&limit=50&offset=0'));
    expect(options()).toEqual(['', 'service-1', 'service-2', 'service-3']);
  });

  // Draws the panel at / and a probe at the node's page, which shows the node
  // it was opened for and the state it was opened with. Returns the path of each
  // page opened, in order.
  function renderWithNodePage() {
    function NodePageProbe() {
      const { fqn } = useParams();
      const { state } = useLocation();
      return <div data-testid="node-page">{JSON.stringify({ fqn, state })}</div>;
    }
    const pushed: string[] = [];
    function HistoryProbe() {
      const { key, pathname } = useLocation();
      useEffect(() => { pushed.push(pathname); }, [key, pathname]);
      return null;
    }
    render(
      <MemoryRouter initialEntries={['/']}>
        <HistoryProbe />
        <Routes>
          <Route path="/" element={<NodesCatalogPanel />} />
          <Route path="/node/:fqn" element={<NodePageProbe />} />
        </Routes>
      </MemoryRouter>,
    );
    return pushed;
  }
  const FCT_ORDERS_PAGE = JSON.stringify({
    fqn: 'service-1.an.fct_orders', state: { from: { type: 'nodes' }, operation: 'run' },
  });

  it("opens the node's page with a click on any cell of its row, which stays a table row", async () => {
    const pushed = renderWithNodePage();
    const row = (await screen.findByText('fct_orders')).closest('tr')!;
    expect(screen.getAllByRole('row')).toContain(row);
    expect(row).not.toHaveAttribute('tabindex');
    await userEvent.setup().click(within(row).getByText('82%'));
    expect(screen.getByTestId('node-page')).toHaveTextContent(FCT_ORDERS_PAGE);
    expect(pushed).toEqual(['/', '/node/service-1.an.fct_orders']);
  });

  it.each([
    ['Enter', (user: UserEvent, link: HTMLElement) => { link.focus(); return user.keyboard('{Enter}'); }],
    ['a click', (user: UserEvent, link: HTMLElement) => user.click(link)],
  ])("opens the node's page once with %s on the link that names it, in the row's first cell", async (_, press) => {
    const pushed = renderWithNodePage();
    const row = (await screen.findByText('fct_orders')).closest('tr')!;
    const link = within(row.children[0] as HTMLElement).getByRole('link', { name: 'fct_orders' });
    await press(userEvent.setup(), link);
    expect(screen.getByTestId('node-page')).toHaveTextContent(FCT_ORDERS_PAGE);
    expect(pushed).toEqual(['/', '/node/service-1.an.fct_orders']);
  });

  it('shows empty state when there are no nodes', async () => {
    fetchMock.mockImplementation(withLookups(() => {
      return Promise.resolve({ ok: true, json: async () => ({ total_count: 0, nodes: [] }) });
    }));
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    expect(await screen.findByText('No release has been promoted yet.')).toBeInTheDocument();
  });

  it('shows a loading strip, not the empty state, until the first page arrives', async () => {
    let resolvePage!: (v: any) => void;
    fetchMock.mockImplementation(withLookups(() => {
      return new Promise(r => { resolvePage = r; });
    }));
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    expect(screen.getByText(/Loading nodes/i)).toBeInTheDocument();
    expect(screen.queryByText(/No release has been promoted yet/i)).not.toBeInTheDocument();

    await vi.waitFor(() => expect(resolvePage).toBeDefined());
    await act(async () => { resolvePage({ ok: true, json: async () => ({ total_count: 0, nodes: [] }) }); });
    expect(await screen.findByText(/No release has been promoted yet/i)).toBeInTheDocument();
    expect(screen.queryByText(/Loading nodes/i)).not.toBeInTheDocument();
  });

  it('shows no node count until the first page arrives', async () => {
    let resolvePage!: (v: any) => void;
    fetchMock.mockImplementation(withLookups(() => {
      return new Promise(r => { resolvePage = r; });
    }));
    const { container } = render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    expect(container.querySelector('.section-header__count')).not.toBeInTheDocument();

    await vi.waitFor(() => expect(resolvePage).toBeDefined());
    await act(async () => { resolvePage({ ok: true, json: async () => page }); });
    await screen.findByText('fct_orders');
    expect(container.querySelector('.section-header__count')).toHaveTextContent('2');
  });

  it('says no node matches when a filter returns nothing', async () => {
    fetchMock.mockImplementation(withLookups((url: string) => {
      if (url.includes('search=nope')) {
        return Promise.resolve({ ok: true, json: async () => ({ total_count: 0, nodes: [] }) });
      }
      return Promise.resolve({ ok: true, json: async () => page });
    }));
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    await screen.findByText('fct_orders');
    fireEvent.change(screen.getByPlaceholderText(/table name/i), { target: { value: 'nope' } });
    expect(await screen.findByText('No node in the live release matches this filter.')).toBeInTheDocument();
    expect(screen.queryByText(/No release has been promoted yet/i)).not.toBeInTheDocument();
  });

  it('lists a never-run node with "never" and dashes', async () => {
    const neverRan = { project_name: 'service-1', schema_name: 'an', table_name: 'stg_backfill',
      task_count: 0, success_rate_pct: null, median_duration_sec: null, p95_duration_sec: null,
      last_status: null, last_run_at: null, operation: 'run', timeout_seconds: 3600, timeout_declared: false,
      node_type: 'dbt-model', dormant: true };
    fetchMock.mockImplementation(withLookups(() => {
      return Promise.resolve({ ok: true, json: async () => ({ total_count: 3, nodes: [...page.nodes, neverRan] }) });
    }));
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);

    const row = (await screen.findByText('stg_backfill')).closest('tr') as HTMLElement;
    const cells = Array.from(row.querySelectorAll('td')).map(td => td.textContent?.trim());
    expect(cells.slice(1)).toEqual(['never', '—', '—', '—']);
    expect(row.textContent).not.toMatch(/NaN|Invalid Date|undefined|null/);
    // The node belongs to no schedule: a dormant chip says so beside its name.
    const chip = row.querySelector('.nodes-node-name .pill-sm') as HTMLElement;
    expect(chip.textContent).toBe('dormant');
    expect(chip.getAttribute('title')).toBe('No schedule tag: you run it by hand. Last run: never.');

    // A node that ran keeps its pill, its time and its stats, with no chip.
    const ran = (screen.getByText('fct_orders')).closest('tr') as HTMLElement;
    expect(ran.querySelector('.nodes-node-name .pill-sm')).toBeNull();
    expect(Array.from(ran.querySelectorAll('td')).map(td => td.textContent?.trim())[3]).toBe('51');
  });

  it('sends dormant_only when the Dormant only box is ticked or the URL has dormant=1', async () => {
    const listReads = () => fetchMock.mock.calls.map(([u]) => String(u)).filter(u => u.startsWith('/api/nodes?'));
    const dormantOf = (url: string) => new URLSearchParams(url.split('?')[1]).get('dormant');

    const unfiltered = render(<MemoryRouter initialEntries={['/?tab=nodes']}><NodesCatalogPanel /></MemoryRouter>);
    await screen.findByText('fct_orders');
    const box = screen.getByLabelText('Dormant only') as HTMLInputElement;
    expect(box).not.toBeChecked();
    expect(listReads().map(dormantOf)).toEqual([null]);

    fireEvent.click(box);
    expect(box).toBeChecked();
    await vi.waitFor(() => expect(listReads().map(dormantOf)).toEqual([null, '1']));
    unfiltered.unmount();

    fetchMock.mockClear();
    render(<MemoryRouter initialEntries={['/?tab=nodes&dormant=1']}><NodesCatalogPanel /></MemoryRouter>);
    await screen.findByText('fct_orders');
    expect(screen.getByLabelText('Dormant only')).toBeChecked();
    expect(listReads().map(dormantOf)).toEqual(['1']);
  });

  it('removes dormant from the URL when Dormant only is unticked, and lists every node again', async () => {
    function SearchProbe() {
      return <div data-testid="search">{useLocation().search}</div>;
    }
    render(
      <MemoryRouter initialEntries={['/?tab=nodes&dormant=1']}>
        <NodesCatalogPanel />
        <SearchProbe />
      </MemoryRouter>,
    );
    await screen.findByText('fct_orders');
    const box = screen.getByLabelText('Dormant only');
    expect(box).toBeChecked();

    fireEvent.click(box);

    expect(box).not.toBeChecked();
    expect(screen.getByTestId('search')).toHaveTextContent(/^\?tab=nodes$/);
    const listReads = () => fetchMock.mock.calls.map(([u]) => String(u)).filter(u => u.startsWith('/api/nodes?'));
    await vi.waitFor(() => expect(listReads()).toHaveLength(2));
    expect(new URLSearchParams(listReads()[1].split('?')[1]).has('dormant')).toBe(false);
  });

  it('says no node of the live release matches while Dormant only is ticked and none is dormant', async () => {
    fetchMock.mockImplementation(withLookups(() => {
      return Promise.resolve({ ok: true, json: async () => ({ total_count: 0, nodes: [] }) });
    }));
    render(<MemoryRouter initialEntries={['/?tab=nodes&dormant=1']}><NodesCatalogPanel /></MemoryRouter>);
    expect(await screen.findByText('No node in the live release matches this filter.')).toBeInTheDocument();
  });

  it('does not refetch the node list on a timer', async () => {
    vi.useFakeTimers();
    const catalogCalls = () =>
      fetchMock.mock.calls.filter(([url]) => /\/api\/nodes\?/.test(String(url))).length;
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    await act(async () => { await vi.advanceTimersByTimeAsync(250); });
    expect(catalogCalls()).toBe(1);
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(catalogCalls()).toBe(1);
  });

  it('renders an error strip when the fetch fails', async () => {
    fetchMock.mockImplementation(withLookups(() => {
      return Promise.resolve({ ok: false, json: async () => ({ error: 'boom' }) });
    }));
    const { container } = render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    expect(await screen.findByText(/Failed to load nodes/i)).toBeInTheDocument();
    expect(container.querySelector('.info-strip--error')).toBeInTheDocument();
    // empty-state must NOT show alongside an error
    expect(screen.queryByText(/No release has been promoted yet/i)).not.toBeInTheDocument();
  });

  it('hides Load more when all rows are loaded', async () => {
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    await screen.findByText('fct_orders');
    expect(screen.queryByRole('button', { name: /load more/i })).not.toBeInTheDocument();
  });

  it('ignores a stale response that resolves after a newer one', async () => {
    vi.useFakeTimers();
    let resolveStale!: (v: any) => void;
    const stalePromise = new Promise(r => { resolveStale = r; });
    const pageNew = { total_count: 1, nodes: [
      { project_name: 'svc', schema_name: 'an', table_name: 'NEW_NODE',
        task_count: 1, success_rate_pct: 100, median_duration_sec: 1, p95_duration_sec: 1,
        last_status: 'succeeded', last_run_at: '2026-06-08T11:00:00Z' } ] };
    const pageStale = { total_count: 99, nodes: [
      { project_name: 'svc', schema_name: 'an', table_name: 'STALE_NODE',
        task_count: 1, success_rate_pct: 0, median_duration_sec: 1, p95_duration_sec: 1,
        last_status: 'failed', last_run_at: '2026-06-08T10:00:00Z' } ] };
    let catalogCall = 0;
    fetchMock.mockReset();
    fetchMock.mockImplementation(withLookups(() => {
      catalogCall += 1;
      if (catalogCall === 1) return stalePromise;                       // mount catalog page — deferred
      return Promise.resolve({ ok: true, json: async () => pageNew });  // post-search catalog page
    }));
    render(<MemoryRouter><NodesCatalogPanel /></MemoryRouter>);
    await act(async () => { await vi.advanceTimersByTimeAsync(250); });         // fire mount debounce → call 1 (pending)

    fireEvent.change(screen.getByPlaceholderText(/table name/i), { target: { value: 'x' } });
    await act(async () => { await vi.advanceTimersByTimeAsync(250); });         // fire call 2 → resolves pageNew
    expect(screen.getByText('NEW_NODE')).toBeInTheDocument();

    resolveStale({ ok: true, json: async () => pageStale });                    // late stale response arrives
    await act(async () => { await vi.advanceTimersByTimeAsync(0); });

    expect(screen.queryByText('STALE_NODE')).not.toBeInTheDocument();           // stale must be ignored
    expect(screen.getByText('NEW_NODE')).toBeInTheDocument();
    vi.useRealTimers();
  });
});
