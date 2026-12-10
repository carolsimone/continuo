// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach } from 'vitest';
import { render, waitFor, fireEvent, screen, within } from '@testing-library/react';
import { MemoryRouter, Routes, Route } from 'react-router';
import DetailPage from '../../src/client/DetailPage';
import type { ScheduleGraph } from '../../src/client/types';
import { edge, graphNode } from './fixtures/random-graph';

const RUN_ID = 'run-1';
const SCHED = 'hourly-events';
const CSV_NODE_ID = 'svc1.public.vendor_feed';

// Answers each request from the first route whose pattern the URL contains,
// as the ui server would; the page's reads are its only way to the server.
function serve(routes: Record<string, () => unknown>) {
  return vi.fn(async (input: RequestInfo | URL) => {
    const url = typeof input === 'string' ? input : input.toString();
    for (const [pattern, handler] of Object.entries(routes)) {
      if (url.includes(pattern)) {
        const body = handler();
        return { ok: true, status: 200, json: async () => body } as Response;
      }
    }
    return { ok: true, status: 200, json: async () => ({}) } as Response;
  });
}

// The schedule's latest page with the given graph and one last run, which the
// card needs. The specific `/api/schedules/:name/...` routes must precede the
// broad `/api/schedules` list route.
function routesFor(graph: ScheduleGraph) {
  return {
    [`/api/schedules/${SCHED}/graph`]: () => graph,
    [`/api/schedules/${SCHED}/runs`]: () => ({ runs: [], total_count: 12 }),
    '/api/schedules': () => ({ schedules: [{ schedule_name: SCHED, last_run_id: RUN_ID }] }),
    [`/api/runs/${RUN_ID}/graph`]: () => ({ ...graph, run_promotion_seq: 1, latest_promotion_seq: 1 }),
    [`/api/runs/${RUN_ID}`]: () => ({
      run_id: RUN_ID, schedule_name: SCHED, status: 'succeeded',
      created_at: null, started_at: null, completed_at: null, cancelled_at: null, cancelled_by: '',
    }),
  };
}

const ONE_NODE: ScheduleGraph = { nodes: [graphNode(CSV_NODE_ID, 'python-csv')], edges: [] };

function renderLatest(graph: ScheduleGraph) {
  vi.stubGlobal('fetch', serve(routesFor(graph)));
  return render(
    <MemoryRouter initialEntries={[`/schedule/${SCHED}/latest`]}>
      <Routes>
        <Route path="/schedule/:name/latest" element={<DetailPage mode="latest" />} />
        <Route path="/node/:id" element={<p>node page</p>} />
      </Routes>
    </MemoryRouter>,
  );
}

const chip = (container: HTMLElement, id: string) =>
  container.querySelector(`.rows-chip[data-node-id="${id}"]`) as HTMLElement | null;
const card = (container: HTMLElement) => container.querySelector('.selected-node-card') as HTMLElement | null;

async function selectChip(container: HTMLElement, id: string) {
  await waitFor(() => expect(chip(container, id)).not.toBeNull());
  fireEvent.click(chip(container, id)!);
  await waitFor(() => expect(card(container)).not.toBeNull());
  return card(container)!;
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe('Selected node card', () => {
  it('is not shown, and offers no link, while no node is selected', async () => {
    const { container } = renderLatest(ONE_NODE);
    await waitFor(() => expect(chip(container, CSV_NODE_ID)).not.toBeNull());
    expect(card(container)).toBeNull();
    expect(screen.queryByRole('link', { name: /open node detail/i })).toBeNull();
  });

  it('sits at the top of the right column, above Past Runs, and floats nothing over the graph', async () => {
    const { container } = renderLatest(ONE_NODE);
    const shown = await selectChip(container, CSV_NODE_ID);
    const column = container.querySelector('.detail-right-col')!;
    expect(column.firstElementChild).toBe(shown);
    expect(shown.nextElementSibling?.textContent).toContain('Past Runs');
    // Nothing about the selected node sits in the graph card.
    expect(container.querySelector('.detail-graph-card')!.textContent).not.toContain('Depends on');
  });

  it("names the selected node with its family icon, both counts and the link to its page", async () => {
    const { container } = renderLatest(ONE_NODE);
    const shown = await selectChip(container, CSV_NODE_ID);
    expect(shown.querySelector('.section-header__title')?.textContent).toBe('Selected node');
    const name = shown.querySelector('.selected-node-card__name')!;
    expect(name.querySelector('[data-node-type-icon="python-csv"]')).not.toBeNull();
    expect(name.textContent).toBe('vendor_feed');
    expect(shown.textContent).toContain('Depends on (0)');
    expect(shown.textContent).toContain('Required by (0)');
    const link = within(shown).getByRole('link', { name: /open node detail/i });
    expect(link.getAttribute('href')).toBe(`/node/${CSV_NODE_ID}`);
    fireEvent.click(link);
    expect(await screen.findByText('node page')).toBeInTheDocument();
  });

  it('clears the selection with ×', async () => {
    const { container } = renderLatest(ONE_NODE);
    const shown = await selectChip(container, CSV_NODE_ID);
    expect(chip(container, CSV_NODE_ID)!.className).toContain('rows-chip--selected');
    fireEvent.click(within(shown).getByRole('button', { name: 'Clear selection' }));
    expect(card(container)).toBeNull();
    expect(chip(container, CSV_NODE_ID)!.className).not.toContain('rows-chip--selected');
  });
});

// src@0 (12 sources) → core@1 (hub) → mart@2 (report): the hub depends on 12
// nodes and one node requires it.
describe('Selected node card, the lists of neighbours', () => {
  const sources = Array.from({ length: 12 }, (_, i) => `src.a.t${String(i).padStart(2, '0')}`);
  const HUB_GRAPH: ScheduleGraph = {
    nodes: [...sources.map((id) => graphNode(id)), graphNode('core.a.hub'), graphNode('mart.a.report')],
    edges: [...sources.map((id) => edge(id, 'core.a.hub')), edge('core.a.hub', 'mart.a.report')],
  };

  async function selectHub() {
    const view = renderLatest(HUB_GRAPH);
    await waitFor(() => expect(view.container.querySelector('button.rows-box[data-box-id="core@1"]')).not.toBeNull());
    fireEvent.click(view.container.querySelector('button.rows-box[data-box-id="core@1"]')!);
    return { ...view, shown: await selectChip(view.container, 'core.a.hub') };
  }
  const listOf = (shown: HTMLElement, side: 'upstream' | 'downstream') =>
    shown.querySelector(`.selected-node-card__nodes[data-side="${side}"]`) as HTMLElement;

  it('lists up to 10 nodes in id order by the name their chip shows, then how many more', async () => {
    const { shown } = await selectHub();
    expect(shown.textContent).toContain('Depends on (12)');
    expect(shown.textContent).toContain('Required by (1)');
    const upstream = listOf(shown, 'upstream');
    expect(within(upstream).getAllByRole('button').map((b) => b.textContent)).toEqual(
      ['t00', 't01', 't02', 't03', 't04', 't05', 't06', 't07', 't08', 't09'],
    );
    expect(upstream.querySelector('.selected-node-card__more')?.textContent).toBe('+2 more');
    // Each name is titled with the node's full id.
    expect(within(upstream).getAllByRole('button')[0].getAttribute('title')).toBe('src.a.t00');
    expect(within(listOf(shown, 'downstream')).getAllByRole('button').map((b) => b.textContent)).toEqual(['report']);
    expect(listOf(shown, 'downstream').querySelector('.selected-node-card__more')).toBeNull();
  });

  it('selects a listed node with a click, opening its box', async () => {
    const { container, shown } = await selectHub();
    expect(container.querySelector('button.rows-box[data-box-id="mart@2"]')).not.toBeNull();
    fireEvent.click(within(listOf(shown, 'downstream')).getByRole('button', { name: 'report' }));
    await waitFor(() => expect(container.querySelector('.rows-open[data-box-id="mart@2"]')).not.toBeNull());
    expect(chip(container, 'mart.a.report')!.className).toContain('rows-chip--selected');
    expect(card(container)!.querySelector('.selected-node-card__name')?.textContent).toBe('report');
    expect(card(container)!.textContent).toContain('Depends on (1)');
  });
});

// An unknown-external node is a table a node reads and no node builds: it has
// no node page, so a click only highlights the nodes it feeds.
describe('Selected node card for an unknown-external node', () => {
  const UNKNOWN_EXTERNAL_ID = '.raw.external_probe';
  const READER_ID = 'svc1.public.reader';
  const GRAPH: ScheduleGraph = {
    nodes: [graphNode(UNKNOWN_EXTERNAL_ID, 'unknown-external'), graphNode(READER_ID)],
    edges: [edge(UNKNOWN_EXTERNAL_ID, READER_ID)],
  };

  it('names it as its chip does, with its schema, and offers no link', async () => {
    const { container } = renderLatest(GRAPH);
    const shown = await selectChip(container, UNKNOWN_EXTERNAL_ID);
    expect(shown.querySelector('.selected-node-card__name')?.textContent).toBe('raw.external_probe');
    expect(chip(container, UNKNOWN_EXTERNAL_ID)!.textContent).toContain('raw.external_probe');
    expect(shown.textContent).toContain('Required by (1)');
    expect(within(shown).queryByRole('link', { name: /open node detail/i })).toBeNull();
  });

  it('lists it by the name its chip shows when it is a neighbour, and still links an ordinary node', async () => {
    const { container } = renderLatest(GRAPH);
    const shown = await selectChip(container, READER_ID);
    expect(shown.querySelector('.selected-node-card__name')?.textContent).toBe('reader');
    expect(shown.textContent).toContain('Depends on (1)');
    const listed = within(shown).getByRole('button', { name: 'raw.external_probe' });
    expect(listed.getAttribute('title')).toBe(UNKNOWN_EXTERNAL_ID);
    expect(within(shown).getByRole('link', { name: /open node detail/i }).getAttribute('href')).toBe(`/node/${READER_ID}`);
  });
});

describe('Past Runs, hidden and shown', () => {
  it('folds the right column into a bar with Hide, the card with it, and shows both again from the bar', async () => {
    const { container } = renderLatest(ONE_NODE);
    await selectChip(container, CSV_NODE_ID);
    fireEvent.click(screen.getByRole('button', { name: /^Hide/ }));

    expect(card(container)).toBeNull();
    expect(screen.queryByText('Past Runs')).toBeNull();
    const bar = screen.getByRole('button', { name: 'Past Runs (12)' });
    expect(container.querySelector('.detail-right-col')!.className).toContain('detail-right-col--folded');
    // The graph keeps its colours while the card is hidden.
    expect(chip(container, CSV_NODE_ID)!.className).toContain('rows-chip--selected');

    fireEvent.click(bar);
    expect(card(container)).not.toBeNull();
    expect(screen.getByText('Past Runs')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Past Runs (12)' })).toBeNull();
  });

  it('starts with the column shown on a new visit to the page', async () => {
    const first = renderLatest(ONE_NODE);
    fireEvent.click(await screen.findByRole('button', { name: /^Hide/ }));
    expect(screen.getByRole('button', { name: 'Past Runs (12)' })).toBeInTheDocument();
    first.unmount();

    renderLatest(ONE_NODE);
    expect(await screen.findByRole('button', { name: /^Hide/ })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Past Runs (12)' })).toBeNull();
  });

  it('hands the focus from Hide to the bar and back, so a keyboard user keeps their place', async () => {
    renderLatest(ONE_NODE);
    const hide = await screen.findByRole('button', { name: /^Hide/ });
    hide.focus();
    fireEvent.click(hide, { detail: 0 });
    const bar = screen.getByRole('button', { name: 'Past Runs (12)' });
    expect(document.activeElement).toBe(bar);
    fireEvent.click(bar, { detail: 0 });
    expect(document.activeElement).toBe(screen.getByRole('button', { name: /^Hide/ }));
  });
});
