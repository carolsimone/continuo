// @vitest-environment jsdom
import { describe, it, expect, vi } from 'vitest';
import { render, fireEvent } from '@testing-library/react';
import type { GraphNode, GraphEdge, Task } from '../../src/client/types';
import RunLanes from './fixtures/RunLanes';
import { openedNodePage } from './fixtures/RunPage';

const node = (id: string): GraphNode => ({ node_id: id, node_type: 'dbt-model', schedule_name: 's', dormant: false, last_run_at: null });
const task = (id: string, status: string): Task => {
  const [project_name, schema_name, table_name] = id.split('.');
  return { task_id: id, project_name, schema_name, table_name, job_name: id, status, attempt: 0, max_retries: 2, created_at: null };
};
const graph = {
  nodes: [node('core.a.seed'), node('finance.a.rev'), node('finance.a.bad')],
  edges: [{ from_node_id: 'core.a.seed', to_node_id: 'finance.a.rev' } as GraphEdge,
          { from_node_id: 'finance.a.rev', to_node_id: 'finance.a.bad' } as GraphEdge],
};
const tasks = [task('core.a.seed', 'succeeded'), task('finance.a.rev', 'succeeded'), task('finance.a.bad', 'failed')];

describe('RunSwimlane', () => {
  it('renders a lane per project and a node per graph node', () => {
    const { container, getByText } = render(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    expect(getByText('core')).toBeInTheDocument();
    expect(getByText('finance')).toBeInTheDocument();
    expect(container.querySelectorAll('.swim-node').length).toBe(3);
  });

  it("links each node's box to the node's page, on the history of its task's operation, whatever its status", () => {
    const operations = [['core.a.seed', 'run'], ['finance.a.rev', 'test'], ['finance.a.bad', 'build']];
    const { container } = render(
      <RunLanes graph={graph} tasks={operations.map(([id, operation], i) => ({ ...task(id, ['pending', 'skipped', 'failed'][i]), operation }))}
        projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    const boxes = Array.from(container.querySelectorAll('.swim-node'));
    expect(boxes.map((box) => [box.textContent, box.getAttribute('href')])).toEqual([
      ['seed', '/node/core.a.seed'],
      ['rev', '/node/finance.a.rev?operation=test'],
      ['bad', '/node/finance.a.bad?operation=build'],
    ]);
    expect(boxes.map((box) => box.className)).toEqual(['swim-node pend', 'swim-node skip', 'swim-node fail']);
  });

  it("opens the node's page from its box with the way back to the run page as it was", () => {
    const { getByRole } = render(
      <RunLanes address="/schedule/daily?run=r1&view=graph" graph={graph} tasks={tasks}
        projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    fireEvent.click(getByRole('link', { name: 'rev' }));
    expect(openedNodePage()).toEqual({
      address: '/node/finance.a.rev',
      state: { from: { type: 'schedule', name: 'daily', mode: 'run', search: '?run=r1&view=graph' } },
    });
  });

  it('has no links in a collapsed project, whose marks are too small to press', () => {
    const { queryAllByRole } = render(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']}
        collapsed={new Set(['core', 'finance'])} onLaneToggle={vi.fn()} />,
    );
    expect(queryAllByRole('link')).toEqual([]);
  });

  it('marks an edge into a failed node as hot', () => {
    const { container } = render(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    expect(container.querySelectorAll('path.swim-edge-hot').length).toBeGreaterThanOrEqual(1);
  });

  it('collapsing a lane switches its nodes to strip cells', () => {
    const onLaneToggle = vi.fn();
    const { container, getByText, rerender } = render(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={onLaneToggle} />,
    );
    fireEvent.click(getByText('finance').closest('[data-lane]')!);
    expect(onLaneToggle).toHaveBeenCalledWith('finance');
    rerender(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']} collapsed={new Set(['finance'])} onLaneToggle={onLaneToggle} />,
    );
    expect(container.querySelectorAll('.swim-cell').length).toBeGreaterThanOrEqual(1);
  });

  it('renders a graph node with no matching task as pending', () => {
    const g = { nodes: [node('core.a.alone')], edges: [] as GraphEdge[] };
    const { container } = render(
      <RunLanes graph={g} tasks={[]} projectOrder={['core']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    expect(container.querySelectorAll('.swim-node.pend').length).toBe(1);
  });

  it('lays out a zero-edge graph with every node at depth 0 instead of throwing', () => {
    const g = { nodes: [node('core.a.x'), node('core.a.y')], edges: [] as GraphEdge[] };
    const { container } = render(
      <RunLanes graph={g} tasks={[]} projectOrder={['core']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    const nodes = container.querySelectorAll<HTMLElement>('.swim-node');
    expect(nodes.length).toBe(2);
    const lefts = new Set(Array.from(nodes).map((el) => el.style.left));
    expect(lefts.size).toBe(1);
    expect(Number.isFinite(parseFloat(Array.from(lefts)[0]))).toBe(true);
    expect(container.querySelectorAll('.swim-node.pend').length).toBe(2);
  });

  it('paints a cancelled node with the cancel class, not pending', () => {
    const g = { nodes: [node('core.a.stopped')], edges: [] as GraphEdge[] };
    const { container } = render(
      <RunLanes graph={g} tasks={[task('core.a.stopped', 'cancelled')]} projectOrder={['core']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    expect(container.querySelector('.swim-node.cancel')).toBeTruthy();
    expect(container.querySelector('.swim-node.pend')).toBeNull();
  });

  it('paints a stopping node with the stop class, not pending, and names it in the legend', () => {
    const g = { nodes: [node('core.a.stopping')], edges: [] as GraphEdge[] };
    const { container } = render(
      <RunLanes graph={g} tasks={[task('core.a.stopping', 'stopping')]} projectOrder={['core']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    expect(container.querySelector('.swim-node.stop')).toBeTruthy();
    expect(container.querySelector('.swim-node.pend')).toBeNull();
    const text = container.querySelector('.swim-legend')!.textContent ?? '';
    expect(text).toContain('stopping');
    expect(text.indexOf('stopping')).toBeLessThan(text.indexOf('running'));
  });

  it('anchors an edge to a collapsed source cell, not 120px past it where the box would be', () => {
    const g = {
      nodes: [node('core.a.up'), node('finance.a.down')],
      edges: [{ from_node_id: 'core.a.up', to_node_id: 'finance.a.down' } as GraphEdge],
    };
    const { container } = render(
      <RunLanes graph={g} tasks={[]} projectOrder={['core', 'finance']} collapsed={new Set(['core'])} onLaneToggle={vi.fn()} />,
    );
    const cell = container.querySelector<HTMLElement>('.swim-cell')!;
    const cellLeft = parseFloat(cell.style.left); // collapsed source is a 14px cell
    const d = container.querySelector('path.swim-edge, path.swim-edge-hot')!.getAttribute('d')!;
    const startX = parseFloat(d.match(/^M([\d.]+),/)![1]);
    // the edge must start at the cell's right edge (cellLeft + 14), not cellLeft + 134
    expect(startX).toBeGreaterThanOrEqual(cellLeft + 14 - 1);
    expect(startX).toBeLessThanOrEqual(cellLeft + 14 + 1);
  });

  it('starts the node columns after the widest lane label instead of under it', () => {
    const g = { nodes: [node('core.a.x'), node('a-very-long-service-name.a.y')], edges: [] as GraphEdge[] };
    const shortOnly = render(
      <RunLanes graph={{ nodes: [node('core.a.x')], edges: [] }} tasks={[]} projectOrder={['core']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    const shortLeft = parseFloat(shortOnly.container.querySelector<HTMLElement>('.swim-node')!.style.left);
    shortOnly.unmount();
    const { container } = render(
      <RunLanes graph={g} tasks={[]} projectOrder={['core', 'a-very-long-service-name']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    const lefts = Array.from(container.querySelectorAll<HTMLElement>('.swim-node')).map((el) => parseFloat(el.style.left));
    for (const left of lefts) expect(left).toBeGreaterThan(shortLeft);
  });

  it('paints status on the node itself and leaves the project colour to the lane label', () => {
    const { container } = render(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    expect(container.querySelectorAll('.swim-node.ok').length).toBe(2);
    expect(container.querySelectorAll('.swim-node.fail').length).toBe(1);
    for (const el of Array.from(container.querySelectorAll<HTMLElement>('.swim-node'))) {
      expect(el.style.borderColor).toBe('');
    }
    expect(container.querySelectorAll('.swim-lab .swim-dot').length).toBe(2);
  });

  it('shows a legend that names every status the header counts', () => {
    const { container } = render(
      <RunLanes graph={graph} tasks={tasks} projectOrder={['core', 'finance']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    const legend = container.querySelector('.swim-legend')!;
    expect(legend).toBeTruthy();
    for (const label of ['succeeded', 'dispatched', 'queued', 'running', 'failed', 'skipped', 'cancelled', 'pending']) {
      expect(legend.textContent).toContain(label);
    }
    const text = legend.textContent ?? '';
    expect(text.indexOf('queued')).toBeLessThan(text.indexOf('running'));
  });

  it('ends a node title with its plan reason when it has one', () => {
    const g = {
      nodes: [
        { ...node('core.a.seed'), plan_reason: 'columns changed' },
        node('core.a.plain'),
      ],
      edges: [] as GraphEdge[],
    };
    const { container } = render(
      <RunLanes graph={g} tasks={[]} projectOrder={['core']} collapsed={new Set()} onLaneToggle={vi.fn()} />,
    );
    const titles = Array.from(container.querySelectorAll('.swim-node'), (el) => el.getAttribute('title'));
    expect(titles).toContain('core.a.seed — columns changed');
    expect(titles).toContain('core.a.plain');
  });

  it('reads the plan reason from the task when the graph node has none', () => {
    const t = { ...task('core.a.seed', 'succeeded'), plan_reason: 'rebuild: dropped by the load of core.a.x' };
    const { container } = render(
      <RunLanes graph={{ nodes: [node('core.a.seed')], edges: [] }} tasks={[t]} projectOrder={['core']}
        collapsed={new Set(['core'])} onLaneToggle={vi.fn()} />,
    );
    expect(container.querySelector('.swim-cell')!.getAttribute('title'))
      .toBe('core.a.seed — rebuild: dropped by the load of core.a.x');
  });
});
