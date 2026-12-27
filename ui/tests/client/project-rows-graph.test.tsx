// @vitest-environment jsdom
import { useState } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import ProjectRowsGraph from '../../src/client/ProjectRowsGraph';
import type { RequestIdHolder } from '../../src/client/request-id';
import type { GraphEdge, GraphNode } from '../../src/client/types';
import { DAILY_EDGES, DAILY_NODES } from './fixtures/daily-graph';
import { edge, graphNode } from './fixtures/random-graph';

const COLORS = new Map([
  ['core', '#0ea5e9'], ['finance', '#f59e0b'], ['marketing', '#8b5cf6'], ['project-1', '#f43f5e'],
  ['project-2', '#14b8a6'], ['project-3', '#84cc16'], ['project-py', '#d946ef'],
]);

// core.users → core.orders → finance.revenue → core.margin, and finance.costs,
// which only core.margin reads: core@0 (users, orders) → finance@1 (costs,
// revenue) → core@2 (margin).
const WORKED_NODES: GraphNode[] = [
  graphNode('core.a.users', 'dbt-seed'), graphNode('core.a.orders'), graphNode('finance.a.costs', 'dbt-seed'),
  graphNode('finance.a.revenue', 'python-node'), graphNode('core.a.margin'),
];
const WORKED_EDGES: GraphEdge[] = [
  edge('core.a.users', 'core.a.orders'), edge('core.a.orders', 'finance.a.revenue'),
  edge('finance.a.revenue', 'core.a.margin'), edge('finance.a.costs', 'core.a.margin'),
];

const closedBox = (container: HTMLElement, id: string) =>
  container.querySelector(`button.rows-box[data-box-id="${id}"]`) as HTMLButtonElement | null;
const openBox = (container: HTMLElement, id: string) =>
  container.querySelector(`.rows-open[data-box-id="${id}"]`) as HTMLElement | null;
const chip = (container: HTMLElement, id: string) =>
  container.querySelector(`.rows-chip[data-node-id="${id}"]`) as HTMLElement | null;
// The button that selects a node, named after it.
const nameButton = (name: string) => screen.getByRole('button', { name });
const arrow = (container: HTMLElement, from: string, to: string) =>
  container.querySelector(`path.rows-arrow[data-from="${from}"][data-to="${to}"]`) as SVGPathElement | null;
const searchBox = (container: HTMLElement) => container.querySelector('.graph-search-input') as HTMLInputElement;
// Where the graph's own scroll area is scrolled to. jsdom lays nothing out, so
// the area is 0 px wide and high.
const scrolledTo = (container: HTMLElement) => {
  const area = container.querySelector('.rows-scroll') as HTMLElement;
  return { left: area.scrollLeft, top: area.scrollTop };
};
// Where centring a chip scrolls to: its centre in the part of the area right
// of the label column, which stays on top at the left.
const centreOf = (el: HTMLElement) => {
  const labels = el.closest('.rows-stage')!.querySelector('.rows-labels') as HTMLElement;
  return {
    left: Math.max(0, parseFloat(el.style.left) + parseFloat(el.style.width) / 2 - parseFloat(labels.style.width) / 2),
    top: parseFloat(el.style.top) + parseFloat(el.style.height) / 2,
  };
};
const resetButton = () => screen.queryByRole('button', { name: 'Reset layout' });

interface HarnessProps {
  nodes: GraphNode[];
  edges: GraphEdge[];
  initialSelection?: string | null;
  onSelect?: (nodeId: string | null) => void;
  // The dormant nodes' run request ids, which the schedule page holds.
  runRequestIds?: Map<string, RequestIdHolder>;
  // A node that a "Select from outside" button selects, as the schedule
  // page's Selected node card does.
  outsideSelect?: string;
}

// Holds the selection the way the schedule page does: a click reports the node
// to the page, and the page hands the selection back to the view.
function Harness({ nodes, edges, initialSelection = null, onSelect, runRequestIds, outsideSelect }: HarnessProps) {
  const [selected, setSelected] = useState<string | null>(initialSelection);
  const [ownRunRequestIds] = useState(() => new Map<string, RequestIdHolder>());
  return (
    <>
    {outsideSelect && (
      <button type="button" onClick={() => setSelected(outsideSelect)}>Select from outside</button>
    )}
    <ProjectRowsGraph
      graphNodes={nodes}
      graphEdges={edges}
      selectedNodeId={selected}
      onNodeSelect={(nodeId) => {
        onSelect?.(nodeId);
        setSelected(nodeId);
      }}
      projectColors={COLORS}
      runRequestIds={runRequestIds ?? ownRunRequestIds}
    />
    </>
  );
}

function setup(props: HarnessProps) {
  const view = render(<Harness {...props} />);
  return { ...view, poll: (next: Partial<HarnessProps>) => view.rerender(<Harness {...props} {...next} />) };
}

const mockFetch = vi.fn();
beforeEach(() => {
  mockFetch.mockReset();
  vi.stubGlobal('fetch', mockFetch);
});
afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe('ProjectRowsGraph, closed boxes', () => {
  it('keeps the row labels in a column of their own, at the left of the scroll area', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    const column = container.querySelector('.rows-scroll .rows-stage > .rows-labels') as HTMLElement;
    expect(column.querySelectorAll('.rows-label')).toHaveLength(7);
    expect(parseFloat(column.style.width)).toBeGreaterThan(0);
    // Keyboard focus that scrolls the area keeps a box clear of the column.
    const area = container.querySelector('.rows-scroll') as HTMLElement;
    expect(area.style.scrollPaddingLeft).toBe(column.style.width);
  });

  it("opens dev's daily graph as 13 closed boxes in 7 project rows", () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    expect(container.querySelectorAll('button.rows-box')).toHaveLength(13);
    expect(container.querySelectorAll('.rows-open')).toHaveLength(0);
    expect(container.querySelectorAll('.rows-chip')).toHaveLength(0);
    expect(Array.from(container.querySelectorAll('.rows-label'), (l) => l.textContent)).toEqual([
      'core', 'project-1', 'project-py', 'finance', 'project-3', 'marketing', 'project-2',
    ]);
    expect(container.querySelectorAll('path.rows-arrow')).toHaveLength(13);
    expect(resetButton()).toBeNull();
  });

  it("labels each row with its project's colour dot and paints the box's left border in it", () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    const dot = container.querySelector('.rows-label[data-group="finance"] .rows-label__dot') as HTMLElement;
    expect(dot.style.background).toBe('rgb(245, 158, 11)');
    expect(closedBox(container, 'finance@1')!.style.borderLeftColor).toBe('rgb(245, 158, 11)');
  });

  it('shows the node count, the first two table names in the order the work runs and how many more', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    const box = closedBox(container, 'finance@1')!;
    expect(box.querySelector('.rows-box__count')?.textContent).toBe('6 nodes');
    expect(box.querySelector('.rows-box__preview')?.textContent).toBe('seed_fx_rates_eur, fx_transactions_eur');
    expect(box.querySelector('.rows-box__more')?.textContent).toBe('+4 more');
    // A closed box claims no tool: it carries no node type icon.
    expect(box.querySelector('[data-node-type-icon]')).toBeNull();
    // The row names the project, so the box does not repeat it.
    expect(box.textContent).not.toContain('finance');
  });

  it('says "1 node" for a box of one node, and shows no "more" line for two', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    const one = closedBox(container, 'core@4')!;
    expect(one.querySelector('.rows-box__count')?.textContent).toBe('1 node');
    expect(one.querySelector('.rows-box__preview')?.textContent).toBe('dbt_daily_kpis');
    expect(closedBox(container, 'core@1')!.querySelector('.rows-box__more')).toBeNull();
  });

  it('lists up to 10 table names in id order in the hover title, then how many more, marking dormant ones', () => {
    const tables = Array.from({ length: 12 }, (_, i) => `t${String(i).padStart(2, '0')}`);
    const nodes = [
      ...tables.map((t, i) => graphNode(`a.s.${t}`, 'dbt-model', i === 1)),
      graphNode('b.s.reader'),
    ];
    const edges = tables.map((t) => edge(`a.s.${t}`, 'b.s.reader'));
    const { container } = setup({ nodes, edges });
    expect(closedBox(container, 'a@0')!.getAttribute('title')).toBe(
      ['t00', 't01 (dormant)', 't02', 't03', 't04', 't05', 't06', 't07', 't08', 't09', 'and 2 more'].join('\n'),
    );
    expect(closedBox(container, 'b@1')!.getAttribute('title')).toBe('reader');
  });

  it('opens a graph of one box with that box open and no close control', () => {
    const nodes = [graphNode('core.a.x'), graphNode('core.a.y')];
    const { container } = setup({ nodes, edges: [edge('core.a.x', 'core.a.y')] });
    expect(container.querySelectorAll('button.rows-box')).toHaveLength(0);
    const box = openBox(container, 'core@0')!;
    expect(box).not.toBeNull();
    expect(box.querySelector('button')).toBeNull();
    expect(box.textContent).not.toContain('close');
    expect(chip(container, 'core.a.x')).not.toBeNull();
    // With one box no box counts as open, so there is nothing to reset.
    expect(resetButton()).toBeNull();
  });
});

describe('ProjectRowsGraph, opening and closing', () => {
  it('opens a box in place on a click and closes it from its header', async () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'finance@1')!);

    const box = openBox(container, 'finance@1')!;
    expect(box).not.toBeNull();
    expect(box.querySelector('.rows-open__header')?.textContent).toBe('2 nodes close ▴');
    expect(chip(container, 'finance.a.costs')).not.toBeNull();
    expect(chip(container, 'finance.a.revenue')).not.toBeNull();
    // The other boxes stay closed.
    expect(closedBox(container, 'core@0')).not.toBeNull();
    expect(closedBox(container, 'core@2')).not.toBeNull();
    // Arrows now end at the chips inside the open box.
    expect(arrow(container, 'core@0', 'finance.a.revenue')).not.toBeNull();
    expect(arrow(container, 'finance.a.costs', 'core@2')).not.toBeNull();
    expect(arrow(container, 'core@0', 'finance@1')).toBeNull();

    fireEvent.click(box.querySelector('.rows-open__header')!);
    expect(openBox(container, 'finance@1')).toBeNull();
    expect(closedBox(container, 'finance@1')).not.toBeNull();
  });

  it('keeps keyboard focus on a box as it opens and closes', async () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    const user = userEvent.setup();
    closedBox(container, 'finance@1')!.focus();
    await user.keyboard('{Enter}');
    expect(document.activeElement).toBe(openBox(container, 'finance@1')!.querySelector('.rows-open__header'));
    await user.keyboard('{Enter}');
    expect(document.activeElement).toBe(closedBox(container, 'finance@1'));
  });

  it('moves keyboard focus to the search box when Reset layout, which it removes, had it', async () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'core@0')!);
    resetButton()!.focus();
    await userEvent.setup().keyboard('{Enter}');
    expect(resetButton()).toBeNull();
    expect(document.activeElement).toBe(searchBox(container));
  });

  it('leaves focus alone when Reset layout is clicked or tapped', async () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'core@0')!);
    await userEvent.setup().click(resetButton()!);
    expect(resetButton()).toBeNull();
    // A tap that focused the search box would open a phone's keyboard.
    expect(document.activeElement).not.toBe(searchBox(container));
  });

  it('leaves focus in the search box when a search opens a box', () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    searchBox(container).focus();
    fireEvent.change(searchBox(container), { target: { value: 'reven' } });
    expect(openBox(container, 'finance@1')).not.toBeNull();
    expect(document.activeElement).toBe(searchBox(container));
  });

  it('opens several boxes at once', () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'core@0')!);
    fireEvent.click(closedBox(container, 'finance@1')!);
    expect(openBox(container, 'core@0')).not.toBeNull();
    expect(openBox(container, 'finance@1')).not.toBeNull();
    expect(arrow(container, 'core.a.orders', 'finance.a.revenue')).not.toBeNull();
    expect(arrow(container, 'core.a.users', 'core.a.orders')).not.toBeNull();
  });

  it('shows Reset layout once a box is open, and closes every box with it', () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    expect(resetButton()).toBeNull();
    fireEvent.click(closedBox(container, 'core@0')!);
    fireEvent.click(closedBox(container, 'finance@1')!);

    fireEvent.click(resetButton()!);
    expect(container.querySelectorAll('.rows-open')).toHaveLength(0);
    expect(container.querySelectorAll('button.rows-box')).toHaveLength(3);
    expect(resetButton()).toBeNull();
  });

  it('keeps open boxes open across a poll of the same graph, and drops a box that vanished', () => {
    const { container, poll } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'core@0')!);
    fireEvent.click(closedBox(container, 'finance@1')!);

    // A poll answers with new objects holding the same graph.
    poll({ nodes: WORKED_NODES.map((n) => ({ ...n })), edges: WORKED_EDGES.map((e) => ({ ...e })) });
    expect(openBox(container, 'core@0')).not.toBeNull();
    expect(openBox(container, 'finance@1')).not.toBeNull();

    // A promotion takes finance away: its box drops out of the open boxes, so
    // when it comes back it is closed. core@0 still exists and stays open.
    const noFinance = WORKED_NODES.filter((n) => !n.node_id.startsWith('finance.'));
    poll({ nodes: noFinance, edges: [edge('core.a.users', 'core.a.orders'), edge('core.a.orders', 'core.a.margin')] });
    expect(container.querySelector('[data-box-id^="finance"]')).toBeNull();
    poll({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    expect(closedBox(container, 'finance@1')).not.toBeNull();
    expect(openBox(container, 'core@0')).not.toBeNull();
  });
});

describe('ProjectRowsGraph, selection', () => {
  it('selects a node with a click on its chip, and clears it with a second click', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.click(closedBox(container, 'finance@1')!);
    fireEvent.click(chip(container, 'finance.a.revenue')!);
    expect(onSelect).toHaveBeenLastCalledWith('finance.a.revenue');
    expect(chip(container, 'finance.a.revenue')!.className).toContain('rows-chip--selected');
    fireEvent.click(chip(container, 'finance.a.revenue')!);
    expect(onSelect).toHaveBeenLastCalledWith(null);
  });

  it('selects a node, and clears it, with one press of the button that names it', async () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.click(closedBox(container, 'core@0')!);
    const user = userEvent.setup();
    nameButton('users').focus();
    await user.keyboard('{Enter}');
    expect(onSelect.mock.calls).toEqual([['core.a.users']]);
    await user.keyboard(' ');
    expect(onSelect.mock.calls).toEqual([['core.a.users'], [null]]);
    await user.click(nameButton('users'));
    expect(onSelect.mock.calls).toEqual([['core.a.users'], [null], ['core.a.users']]);
  });

  it('unselects the selected node when its box closes', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.click(closedBox(container, 'finance@1')!);
    fireEvent.click(chip(container, 'finance.a.costs')!);
    fireEvent.click(openBox(container, 'finance@1')!.querySelector('.rows-open__header')!);
    expect(onSelect).toHaveBeenLastCalledWith(null);
    expect(closedBox(container, 'finance@1')).not.toBeNull();
  });

  it('keeps a selected node that still exists after a poll selected, with its box open', () => {
    const { container, poll } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'core@2')!);
    fireEvent.click(chip(container, 'core.a.margin')!);
    // The promotion adds a finance node that moves margin to another box.
    poll({
      nodes: [...WORKED_NODES, graphNode('finance.a.more'), graphNode('marketing.a.m')],
      edges: [...WORKED_EDGES, edge('finance.a.revenue', 'marketing.a.m'), edge('marketing.a.m', 'core.a.margin')],
    });
    expect(closedBox(container, 'core@2')).toBeNull();
    expect(openBox(container, 'core@3')).not.toBeNull();
    expect(chip(container, 'core.a.margin')!.className).toContain('rows-chip--selected');
  });

  it('opens the box of a node selected elsewhere on the page, and never clears that selection on mount', () => {
    const onSelect = vi.fn();
    const { container } = setup({
      nodes: WORKED_NODES, edges: WORKED_EDGES, initialSelection: 'finance.a.costs', onSelect,
    });
    expect(openBox(container, 'finance@1')).not.toBeNull();
    expect(chip(container, 'finance.a.costs')!.className).toContain('rows-chip--selected');
    expect(onSelect).not.toHaveBeenCalled();
  });

  it('opens the box of a search match, selects it and scrolls the graph to it, not the page', async () => {
    const pageScroll = vi.spyOn(Element.prototype, 'scrollIntoView');
    const onSelect = vi.fn();
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES, onSelect });

    fireEvent.change(searchBox(container), { target: { value: 'ltv_per' } });
    expect(onSelect).toHaveBeenLastCalledWith('finance.analytics.ltv_per_user');
    expect(openBox(container, 'finance@3')).not.toBeNull();
    await waitFor(() => expect(scrolledTo(container)).toEqual(centreOf(chip(container, 'finance.analytics.ltv_per_user')!)));
    expect(pageScroll).not.toHaveBeenCalled();
    expect(resetButton()).not.toBeNull();
  });

  it('opens the box of a node selected outside the view and scrolls the graph to it', async () => {
    // jsdom lays nothing out and scrolls no page, so a spy on scrollIntoView,
    // the call that would scroll the page, is the only way to see that the
    // page stays where it is.
    const pageScroll = vi.spyOn(Element.prototype, 'scrollIntoView');
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES, outsideSelect: 'finance.analytics.ltv_per_user' });
    fireEvent.click(screen.getByRole('button', { name: 'Select from outside' }));
    expect(openBox(container, 'finance@3')).not.toBeNull();
    await waitFor(() => expect(scrolledTo(container)).toEqual(centreOf(chip(container, 'finance.analytics.ltv_per_user')!)));
    expect(pageScroll).not.toHaveBeenCalled();
  });

  it('leaves the scroll alone when the user selects a chip on screen', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    fireEvent.click(closedBox(container, 'finance@3')!);
    fireEvent.click(chip(container, 'finance.analytics.ltv_per_user')!);
    expect(chip(container, 'finance.analytics.ltv_per_user')!.className).toContain('rows-chip--selected');
    expect(scrolledTo(container)).toEqual({ left: 0, top: 0 });
  });

  it('scrolls to a match already on screen at once, and never again on a later poll', async () => {
    const ext = graphNode('.raw.ad_spend', 'unknown-external');
    const nodes = [ext, ...WORKED_NODES];
    const edges = [edge('.raw.ad_spend', 'core.a.users'), ...WORKED_EDGES];
    const { container, poll } = setup({ nodes, edges });

    // A node in the read from outside row needs no box to open.
    fireEvent.change(searchBox(container), { target: { value: 'ad_spend' } });
    await waitFor(() => expect(scrolledTo(container)).toEqual(centreOf(chip(container, '.raw.ad_spend')!)));

    const area = container.querySelector('.rows-scroll') as HTMLElement;
    area.scrollLeft = 0;
    area.scrollTop = 0;
    poll({ nodes: nodes.map((n) => ({ ...n })), edges: edges.map((e) => ({ ...e })) });
    expect(scrolledTo(container)).toEqual({ left: 0, top: 0 });
  });

  it('scrolls to a second match inside a graph of one box', async () => {
    const nodes = [graphNode('core.a.first'), graphNode('core.a.second')];
    const { container } = setup({ nodes, edges: [edge('core.a.first', 'core.a.second')] });
    fireEvent.change(searchBox(container), { target: { value: 'first' } });
    await waitFor(() => expect(scrolledTo(container)).toEqual(centreOf(chip(container, 'core.a.first')!)));
    fireEvent.change(searchBox(container), { target: { value: 'second' } });
    await waitFor(() => expect(scrolledTo(container)).toEqual(centreOf(chip(container, 'core.a.second')!)));
  });

  it('centres the match in the part of the area right of the label column', async () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    const area = container.querySelector('.rows-scroll') as HTMLElement;
    Object.defineProperty(area, 'clientWidth', { configurable: true, value: 600 });
    Object.defineProperty(area, 'clientHeight', { configurable: true, value: 400 });
    fireEvent.change(searchBox(container), { target: { value: 'dbt_daily' } });

    const c = chip(container, 'core.analytics.dbt_daily_kpis')!;
    const labelWidth = parseFloat((container.querySelector('.rows-labels') as HTMLElement).style.width);
    const centreX = parseFloat(c.style.left) + parseFloat(c.style.width) / 2;
    const centreY = parseFloat(c.style.top) + parseFloat(c.style.height) / 2;
    await waitFor(() => expect(scrolledTo(container)).toEqual({
      left: centreX - (600 + labelWidth) / 2,
      top: Math.max(0, centreY - 200),
    }));
  });

  it('scrolls the graph back to its start on Reset layout', () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    fireEvent.click(closedBox(container, 'core@0')!);
    const area = container.querySelector('.rows-scroll') as HTMLElement;
    area.scrollLeft = 300;
    area.scrollTop = 120;
    fireEvent.click(resetButton()!);
    expect(scrolledTo(container)).toEqual({ left: 0, top: 0 });
  });

  it('takes the first match in id order, whatever order the nodes come in', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: [...DAILY_NODES].reverse(), edges: DAILY_EDGES, onSelect });
    fireEvent.change(searchBox(container), { target: { value: 'seed' } });
    expect(onSelect).toHaveBeenLastCalledWith('core.analytics.seed_card_transactions');
  });

  it('keeps a selection made elsewhere after the search when the search box is emptied', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect, outsideSelect: 'core.a.margin' });
    fireEvent.change(searchBox(container), { target: { value: 'reven' } });
    fireEvent.click(screen.getByRole('button', { name: 'Select from outside' }));
    onSelect.mockClear();
    fireEvent.change(searchBox(container), { target: { value: '' } });
    expect(onSelect).not.toHaveBeenCalled();
    expect(chip(container, 'core.a.margin')!.className).toContain('rows-chip--selected');
    // The box the search opened closes all the same.
    expect(closedBox(container, 'finance@1')).not.toBeNull();
  });

  it('keeps a node the user clicked after the search when the search box is emptied', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.change(searchBox(container), { target: { value: 'reven' } });
    fireEvent.click(chip(container, 'finance.a.costs')!);
    onSelect.mockClear();
    fireEvent.change(searchBox(container), { target: { value: '' } });
    expect(onSelect).not.toHaveBeenCalled();
    expect(chip(container, 'finance.a.costs')!.className).toContain('rows-chip--selected');
  });

  it('keeps a node the user selected again after the search when the search box is emptied', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.change(searchBox(container), { target: { value: 'reven' } });
    fireEvent.click(chip(container, 'finance.a.revenue')!);
    fireEvent.click(chip(container, 'finance.a.revenue')!);
    onSelect.mockClear();
    fireEvent.change(searchBox(container), { target: { value: '' } });
    expect(onSelect).not.toHaveBeenCalled();
    expect(chip(container, 'finance.a.revenue')!.className).toContain('rows-chip--selected');
  });

  it('keeps a node selected before the search, which the search matched, when the search box is emptied', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect, initialSelection: 'finance.a.revenue' });
    fireEvent.change(searchBox(container), { target: { value: 'reven' } });
    fireEvent.change(searchBox(container), { target: { value: 'revenu' } });
    onSelect.mockClear();
    fireEvent.change(searchBox(container), { target: { value: '' } });
    expect(onSelect).not.toHaveBeenCalled();
    expect(chip(container, 'finance.a.revenue')!.className).toContain('rows-chip--selected');
  });

  it('drops the selection the search made when the search box is emptied', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.change(searchBox(container), { target: { value: 'reven' } });
    onSelect.mockClear();
    fireEvent.change(searchBox(container), { target: { value: '' } });
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(onSelect).toHaveBeenCalledWith(null);
  });

  it('unselects a boxed node and closes every box on Reset layout', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, onSelect });
    fireEvent.change(searchBox(container), { target: { value: 'margin' } });
    fireEvent.click(resetButton()!);
    expect(onSelect).toHaveBeenLastCalledWith(null);
    expect(container.querySelectorAll('.rows-open')).toHaveLength(0);
  });
});

// On dev's daily graph `d` first matches daily_transactions, in core@2, and
// `db` moves the match to dbt_daily_kpis, in core@4.
describe('ProjectRowsGraph, the box a search opened', () => {
  const type = (container: HTMLElement, ...values: string[]) => {
    for (const value of values) fireEvent.change(searchBox(container), { target: { value } });
  };

  it('closes when the match moves to a node in another box', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    type(container, 'd');
    expect(openBox(container, 'core@2')).not.toBeNull();
    type(container, 'db', 'dbt', 'dbt_daily');
    expect(openBox(container, 'core@4')).not.toBeNull();
    expect(closedBox(container, 'core@2')).not.toBeNull();
    expect(container.querySelectorAll('.rows-open')).toHaveLength(1);
  });

  it('closes when the search matches no node', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    type(container, 'd', 'dzz');
    expect(container.querySelectorAll('.rows-open')).toHaveLength(0);
    expect(resetButton()).toBeNull();
  });

  it('closes when the search box is emptied', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    type(container, 'd', '');
    expect(container.querySelectorAll('.rows-open')).toHaveLength(0);
  });

  it('closes, and drops the selection the search made, when the search box holds only spaces', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES, onSelect });
    type(container, 'd', '   ');
    expect(container.querySelectorAll('.rows-open')).toHaveLength(0);
    expect(onSelect).toHaveBeenLastCalledWith(null);
  });

  it('stays open while the match moves to another node of the same box', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    type(container, 'd', 'fx_c');
    expect(openBox(container, 'core@2')).not.toBeNull();
    expect(chip(container, 'core.analytics.fx_corridor_monthly')!.className).toContain('rows-chip--selected');
  });

  it('leaves open a box the user opened before the search', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    fireEvent.click(closedBox(container, 'core@2')!);
    type(container, 'd', 'db');
    expect(openBox(container, 'core@2')).not.toBeNull();
    expect(openBox(container, 'core@4')).not.toBeNull();
  });

  it('closes a box the search opened that a poll took away and brought back, once the match leaves it', () => {
    const { container, poll } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    type(container, 'costs');
    expect(openBox(container, 'finance@1')).not.toBeNull();
    const noFinance = WORKED_NODES.filter((n) => !n.node_id.startsWith('finance.'));
    poll({ nodes: noFinance, edges: [edge('core.a.users', 'core.a.orders'), edge('core.a.orders', 'core.a.margin')] });
    poll({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    // The selection the search made brings its box back open.
    expect(openBox(container, 'finance@1')).not.toBeNull();
    type(container, 'margin');
    expect(closedBox(container, 'finance@1')).not.toBeNull();
    expect(openBox(container, 'core@2')).not.toBeNull();
  });

  it('leaves open a box the search opened once the user closes it and opens it again', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    type(container, 'd');
    fireEvent.click(openBox(container, 'core@2')!.querySelector('.rows-open__header')!);
    fireEvent.click(closedBox(container, 'core@2')!);
    type(container, 'db');
    expect(openBox(container, 'core@2')).not.toBeNull();
    expect(openBox(container, 'core@4')).not.toBeNull();
  });

  it('leaves open a box the search opened once the user clicks a chip in it', () => {
    const { container } = setup({ nodes: DAILY_NODES, edges: DAILY_EDGES });
    type(container, 'd');
    fireEvent.click(chip(container, 'core.analytics.revenue_per_user')!);
    type(container, 'db');
    expect(openBox(container, 'core@2')).not.toBeNull();
    expect(openBox(container, 'core@4')).not.toBeNull();
  });
});

describe('ProjectRowsGraph, focus roles', () => {
  it('marks closed boxes by what they hold for the selected node, and dims the rest', () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES, initialSelection: 'finance.a.revenue' });
    expect(closedBox(container, 'core@0')!.className).toContain('rows-box--upstream');
    expect(closedBox(container, 'core@2')!.className).toContain('rows-box--downstream');
    expect(arrow(container, 'core@0', 'finance.a.revenue')!.getAttribute('class')).toContain('rows-arrow--upstream');
    expect(arrow(container, 'finance.a.revenue', 'core@2')!.getAttribute('class')).toContain('rows-arrow--downstream');
    expect(arrow(container, 'finance.a.costs', 'core@2')!.getAttribute('class')).toContain('rows-arrow--dim');
    // costs shares the selected node's box but is not related to it.
    expect(chip(container, 'finance.a.costs')!.className).toContain('rows-chip--dim');
    expect(chip(container, 'core.a.margin')).toBeNull();
  });

  it('reads "depends on" for a closed box that holds both kinds, and dims an unrelated one', () => {
    // Only a node in no box can sit between two nodes of one box: here an
    // unknown-external node that a.s.p feeds and a.s.c reads.
    const nodes = [
      graphNode('a.s.p'), graphNode('.raw.mid', 'unknown-external'), graphNode('a.s.c'),
      graphNode('b.s.other'), graphNode('d.s.reader'),
    ];
    const edges = [edge('a.s.p', '.raw.mid'), edge('.raw.mid', 'a.s.c'), edge('b.s.other', 'd.s.reader')];
    const { container } = setup({ nodes, edges, initialSelection: '.raw.mid' });
    expect(closedBox(container, 'a@0')!.className).toContain('rows-box--upstream');
    expect(closedBox(container, 'b@0')!.className).toContain('rows-box--dim');
    expect(closedBox(container, 'd@1')!.className).toContain('rows-box--dim');
  });
});

describe('ProjectRowsGraph, nodes of no schedule', () => {
  const EXT = '.raw.external_probe';
  const nodes = [graphNode(EXT, 'unknown-external'), graphNode('s.a.m'), graphNode('t.a.n')];
  const edges = [edge(EXT, 's.a.m'), edge('s.a.m', 't.a.n')];

  it('draws an unknown-external node as a grey chip with its external tag, in the read from outside row', () => {
    const { container } = setup({ nodes, edges });
    const label = container.querySelector('.rows-label[data-outside]');
    expect(label?.textContent).toBe('read from outside');
    const c = chip(container, EXT)!;
    expect(c.textContent).toContain('raw.external_probe');
    expect(c.querySelector('.graph-node-chip--external')?.textContent).toBe('external');
    expect(c.querySelector('[data-node-type-icon]')).toBeNull();
    expect(c.style.getPropertyValue('--chip-fill')).toBe('#e2e8f0');
    expect(c.style.getPropertyValue('--chip-border')).toBe('#94a3b8');
    expect(c.className).toBe('rows-chip');
    expect(c.getAttribute('title')).toBe('A table continuo reads and does not build. continuo does not know who builds it.');
    expect(arrow(container, EXT, 's@0')).not.toBeNull();
  });

  it('selects an unknown-external node and marks the box it feeds as "required by"', () => {
    const { container } = setup({ nodes, edges });
    fireEvent.click(chip(container, EXT)!);
    expect(chip(container, EXT)!.className).toContain('rows-chip--selected');
    expect(closedBox(container, 's@0')!.className).toContain('rows-box--downstream');
    expect(closedBox(container, 't@1')!.className).toContain('rows-box--dim');
  });

  it('keeps the outside row apart from a project named outside', () => {
    const { container } = setup({ nodes: [graphNode(EXT, 'unknown-external'), graphNode('outside.a.m')], edges: [edge(EXT, 'outside.a.m')] });
    expect(Array.from(container.querySelectorAll('.rows-label'), (l) => l.textContent)).toEqual(['read from outside', 'outside']);
    expect(container.querySelector('.rows-label[data-group="outside"] .rows-label__dot')).not.toBeNull();
    expect(container.querySelector('.rows-label[data-outside] .rows-label__dot')).toBeNull();
  });

  it('has no outside row when the graph has no unknown-external node', () => {
    const { container } = setup({ nodes: WORKED_NODES, edges: WORKED_EDGES });
    expect(container.querySelector('.rows-label[data-outside]')).toBeNull();
  });
});

describe('ProjectRowsGraph, node chips', () => {
  it("shows each chip's family icon, and none for an empty node type", () => {
    const nodes = [
      graphNode('s.sch.a', 'dbt-model'), graphNode('s.sch.b', 'python-node'),
      graphNode('s.sch.c', 'python-csv'), graphNode('s.sch.d', ''),
    ];
    const edges = [edge('s.sch.a', 's.sch.b'), edge('s.sch.b', 's.sch.c')];
    const { container } = setup({ nodes, edges });
    const icon = (id: string) => chip(container, id)!.querySelector('[data-node-type-icon]')?.getAttribute('data-node-type-icon') ?? null;
    expect(icon('s.sch.a')).toBe('dbt');
    expect(icon('s.sch.b')).toBe('python');
    expect(icon('s.sch.c')).toBe('python-csv');
    expect(icon('s.sch.d')).toBeNull();
    expect(chip(container, 's.sch.c')!.textContent).toContain('c');
  });

  it("names a node by its table and titles it with the table's full name", () => {
    const { container } = setup({ nodes: [graphNode('core.a.a_rather_long_table_name')], edges: [] });
    const c = chip(container, 'core.a.a_rather_long_table_name')!;
    expect(c.querySelector('.rows-chip__name')?.textContent).toBe('a_rather_long_table_name');
    expect(c.getAttribute('title')).toBe('a_rather_long_table_name');
  });

  it('keeps the full name readable on a chip whose hover title says what the node is', () => {
    const ext = '.raw_landing_zone.a_rather_long_external_table';
    const nodes = [graphNode(ext, 'unknown-external'), graphNode('core.a.reader')];
    const { container } = setup({ nodes, edges: [edge(ext, 'core.a.reader')] });
    const c = chip(container, ext)!;
    expect(c.getAttribute('title')).toBe('A table continuo reads and does not build. continuo does not know who builds it.');
    expect(c.querySelector('.rows-chip__name')?.getAttribute('title')).toBe('raw_landing_zone.a_rather_long_external_table');
  });
});

// A dormant node is a node continuo builds that belongs to no schedule: the
// schedule graph shows it as the upstream of a node it feeds.
describe('ProjectRowsGraph, dormant nodes', () => {
  const DORMANT_ID = 's.a.dormant_m';
  const READER_ID = 's.a.reader';
  const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

  function dormantNode(lastRunAt: string | null = null): GraphNode {
    return { node_id: DORMANT_ID, node_type: 'dbt-model', schedule_name: '', dormant: true, last_run_at: lastRunAt };
  }
  const READER: GraphNode = graphNode(READER_ID);
  const EDGES = [edge(DORMANT_ID, READER_ID)];

  // Answers each run POST with the next reply ('timeout' rejects, as a request
  // that got no answer does) and returns what the POSTs carried.
  function installRun(replies: Array<'timeout' | { status: number; body: unknown }>) {
    const posts: { url: string; body: Record<string, unknown> }[] = [];
    mockFetch.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      posts.push({ url, body: JSON.parse(String(init?.body)) });
      const reply = replies[posts.length - 1];
      if (reply === 'timeout') return Promise.reject(new Error('timeout'));
      return Promise.resolve({ ok: reply.status < 300, status: reply.status, json: async () => reply.body } as Response);
    });
    return posts;
  }

  const runButton = (container: HTMLElement) =>
    within(chip(container, DORMANT_ID)!).getByRole('button', { name: 'Run dormant_m' }) as HTMLButtonElement;

  it('draws a dormant node light grey, solid, with its type icon, a dormant tag and ▶', () => {
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES });
    const c = chip(container, DORMANT_ID)!;
    expect(c.style.getPropertyValue('--chip-fill')).toBe('#f1f5f9');
    expect(c.style.getPropertyValue('--chip-border')).toBe('#94a3b8');
    expect(c.style.getPropertyValue('--chip-text')).toBe('#475569');
    expect(c.querySelector('[data-node-type-icon]')?.getAttribute('data-node-type-icon')).toBe('dbt');
    expect(c.querySelector('.rows-chip__name')?.textContent).toBe('dormant_m');
    expect(c.querySelector('.graph-node-chip--dormant')?.textContent).toBe('dormant');
    expect(runButton(container).textContent).toBe('▶');
    // A node with a schedule carries no tag and no ▶, in the default text colour.
    const reader = chip(container, READER_ID)!;
    expect(reader.style.getPropertyValue('--chip-fill')).toBe('#fff');
    expect(reader.style.getPropertyValue('--chip-text')).toBe('');
    expect(reader.querySelector('.graph-node-chip')).toBeNull();
    expect(within(reader).getAllByRole('button')).toEqual([nameButton('reader')]);
  });

  it('marks the dormant node in the hover title of its closed box', () => {
    const { container } = setup({ nodes: [dormantNode(), READER, graphNode('t.a.x')], edges: [...EDGES, edge(READER_ID, 't.a.x')] });
    expect(closedBox(container, 's@0')!.getAttribute('title')).toBe('dormant_m (dormant)\nreader');
  });

  it('shows the dormant hover title with the last run, and "never" when it never ran', () => {
    const fiveMinutesAgo = new Date(Date.now() - 5 * 60 * 1000).toISOString();
    const { container, poll } = setup({ nodes: [dormantNode(fiveMinutesAgo), READER], edges: EDGES });
    expect(chip(container, DORMANT_ID)!.getAttribute('title')).toBe('No schedule tag: you run it by hand. Last run 5m ago.');
    poll({ nodes: [dormantNode(null), READER] });
    expect(chip(container, DORMANT_ID)!.getAttribute('title')).toBe('No schedule tag: you run it by hand. Last run: never.');
  });

  it('starts a single-node run with one request id when ▶ is clicked, and reuses it on retry', async () => {
    const posts = installRun(['timeout', { status: 200, body: { run_id: 'r1', schedule_name: 'single-node-run-1' } }]);
    const onSelect = vi.fn();
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES, onSelect });

    fireEvent.click(runButton(container));
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(posts[0].url).toBe('/api/nodes/s/a/dormant_m/run');
    expect(posts[0].body).toEqual({ operation: '', request_id: expect.stringMatching(UUID) });
    const strip = await screen.findByText('Could not run dormant_m: Request failed — please try again');
    expect(strip.className).toContain('info-strip--error');

    fireEvent.click(runButton(container));
    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1].body.request_id).toBe(posts[0].body.request_id);
    await waitFor(() => expect(runButton(container).className).toContain('is-success'));
    expect(screen.queryByText(/Could not run/)).toBeNull();
    // A press on ▶ runs the node; it does not select it.
    expect(onSelect).not.toHaveBeenCalled();
  });

  it('keeps the request id across a poll that shows the run an unanswered press made', async () => {
    const posts = installRun(['timeout', { status: 200, body: { run_id: 'r1', schedule_name: 'single-node-run-1' } }]);
    const { container, poll } = setup({ nodes: [dormantNode(null), READER], edges: EDGES });
    fireEvent.click(runButton(container));
    await screen.findByText(/Could not run dormant_m/);
    poll({ nodes: [dormantNode(new Date().toISOString()), { ...READER }] });
    fireEvent.click(runButton(container));
    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1].body.request_id).toBe(posts[0].body.request_id);
  });

  it("keeps a dormant node's unanswered request id when its box closes and opens again", async () => {
    const posts = installRun(['timeout', { status: 200, body: { run_id: 'r1', schedule_name: 'single-node-run-1' } }]);
    // Two boxes: the dormant node's s@0 and t@1, so s@0 can close.
    const { container } = setup({
      nodes: [dormantNode(), READER, graphNode('t.a.x')],
      edges: [...EDGES, edge(READER_ID, 't.a.x')],
    });
    fireEvent.click(closedBox(container, 's@0')!);
    fireEvent.click(runButton(container));
    await screen.findByText(/Could not run dormant_m/);

    fireEvent.click(openBox(container, 's@0')!.querySelector('.rows-open__header')!);
    expect(chip(container, DORMANT_ID)).toBeNull();
    fireEvent.click(closedBox(container, 's@0')!);
    fireEvent.click(runButton(container));

    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1].body.request_id).toBe(posts[0].body.request_id);
  });

  it("keeps a dormant node's unanswered request id when the graph is drawn again", async () => {
    const posts = installRun(['timeout', { status: 200, body: { run_id: 'r1', schedule_name: 'single-node-run-1' } }]);
    // The schedule page holds the ids, so they outlive the graph, which it
    // unmounts while a past run loads.
    const runRequestIds = new Map<string, RequestIdHolder>();
    const first = setup({ nodes: [dormantNode(), READER], edges: EDGES, runRequestIds });
    fireEvent.click(runButton(first.container));
    await screen.findByText(/Could not run dormant_m/);
    first.unmount();

    const again = setup({ nodes: [dormantNode(), READER], edges: EDGES, runRequestIds });
    fireEvent.click(runButton(again.container));
    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1].body.request_id).toBe(posts[0].body.request_id);
  });

  it('mints a new request id for a press after the server answered', async () => {
    const posts = installRun([
      { status: 409, body: { error: 'request id reused with other parameters' } },
      { status: 200, body: { run_id: 'r1', schedule_name: 'single-node-run-1' } },
    ]);
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES });
    fireEvent.click(runButton(container));
    await screen.findByText(/Could not run dormant_m/);
    fireEvent.click(runButton(container));
    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1].body.request_id).toMatch(UUID);
    expect(posts[1].body.request_id).not.toBe(posts[0].body.request_id);
  });

  it('runs the node once on Enter on a focused ▶, without selecting the node', async () => {
    const posts = installRun([{ status: 200, body: { run_id: 'r1', schedule_name: 'single-node-run-1' } }]);
    const onSelect = vi.fn();
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES, onSelect });
    const user = userEvent.setup();

    runButton(container).focus();
    await user.keyboard('{Enter}');
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(onSelect).not.toHaveBeenCalled();

    // Enter on a node's name selects the node, so the check above can tell a
    // selection when there is one.
    nameButton('reader').focus();
    await user.keyboard('{Enter}');
    expect(onSelect).toHaveBeenCalledWith(READER_ID);
    expect(posts).toHaveLength(1);
  });

  it("puts a dormant node's name and its ▶ side by side, neither button inside another", () => {
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES });
    const buttons = screen.getAllByRole('button');
    expect(buttons).toContain(nameButton('dormant_m'));
    expect(buttons).toContain(runButton(container));
    for (const button of buttons) {
      expect(button.parentElement!.closest('button, [role="button"]')).toBeNull();
    }
  });

  it("describes the button that names a node of no schedule with the chip's hover title", () => {
    setup({ nodes: [dormantNode(), READER], edges: EDGES });
    expect(nameButton('dormant_m')).toHaveAccessibleDescription('No schedule tag: you run it by hand. Last run: never.');
  });

  it('says why a refused run did not start', async () => {
    installRun([{ status: 400, body: { error: 'node s.a.dormant_m is not in the live release' } }]);
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES });
    fireEvent.click(runButton(container));
    expect(await screen.findByText('Could not run dormant_m: node s.a.dormant_m is not in the live release'))
      .toBeInTheDocument();
    expect(screen.getByRole('alert')).toHaveTextContent('Could not run dormant_m: node s.a.dormant_m');
  });

  it('selects a dormant node with a click on its chip, not on its ▶', () => {
    const onSelect = vi.fn();
    const { container } = setup({ nodes: [dormantNode(), READER], edges: EDGES, onSelect });
    fireEvent.click(chip(container, DORMANT_ID)!);
    expect(onSelect).toHaveBeenCalledWith(DORMANT_ID);
    expect(mockFetch).not.toHaveBeenCalled();
  });
});
