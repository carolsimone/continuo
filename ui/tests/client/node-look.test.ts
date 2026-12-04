import { describe, expect, it } from 'vitest';
import { NODE_TYPE_LOOKS, chipStyle, nodeLookOf } from '../../src/client/node-look';
import { NODE_TYPES } from '../../src/server/generated/vocabulary.gen';
import type { GraphNode } from '../../src/client/types';

function node(nodeId: string, nodeType: string, extra: Partial<GraphNode> = {}): GraphNode {
  return { node_id: nodeId, node_type: nodeType, schedule_name: 's', dormant: false, last_run_at: null, ...extra };
}

describe('nodeLookOf', () => {
  it('has a look for every node type of the contract', () => {
    const missing = NODE_TYPES.filter((t) => !Object.prototype.hasOwnProperty.call(NODE_TYPE_LOOKS, t));
    expect(missing).toEqual([]);
  });

  it('draws a node continuo builds white, with its type icon, its table name and that name as its title', () => {
    for (const nodeType of ['dbt-model', 'dbt-seed', 'python-node', 'python-csv']) {
      expect(nodeLookOf(node('core.analytics.orders', nodeType))).toEqual({
        fill: '#fff',
        border: '#d1d5db',
        text: null,
        iconType: nodeType,
        label: 'orders',
        chip: null,
        title: 'orders',
        runByHand: false,
      });
    }
  });

  it('draws an unknown-external node grey, named with its schema, with an external chip and no icon', () => {
    expect(nodeLookOf(node('.raw.external_probe', 'unknown-external'))).toEqual({
      fill: '#e2e8f0',
      border: '#94a3b8',
      text: null,
      iconType: null,
      label: 'raw.external_probe',
      chip: 'external',
      title: 'A table continuo reads and does not build. continuo does not know who builds it.',
      runByHand: false,
    });
  });

  it('lays the dormant look over the kind, keeping its icon, and offers a run by hand', () => {
    const look = nodeLookOf(node('core.analytics.backfill', 'dbt-model', { dormant: true, last_run_at: null }));
    expect(look).toEqual({
      fill: '#f1f5f9',
      border: '#94a3b8',
      text: '#475569',
      iconType: 'dbt-model',
      label: 'backfill',
      chip: 'dormant',
      title: 'No schedule tag: you run it by hand. Last run: never.',
      runByHand: true,
    });
  });

  it('says when a dormant node last ran', () => {
    const fiveMinutesAgo = new Date(Date.now() - 5 * 60 * 1000).toISOString();
    const look = nodeLookOf(node('core.analytics.backfill', 'dbt-model', { dormant: true, last_run_at: fiveMinutesAgo }));
    expect(look.title).toBe('No schedule tag: you run it by hand. Last run 5m ago.');
  });

  it('keeps the unknown-external look on an unknown-external node marked dormant', () => {
    const look = nodeLookOf(node('.raw.external_probe', 'unknown-external', { dormant: true }));
    expect(look.chip).toBe('external');
    expect(look.runByHand).toBe(false);
  });

  it('draws a node of an empty or unknown type as a built node with no icon type of its own', () => {
    expect(nodeLookOf(node('core.analytics.orders', '')).fill).toBe('#fff');
    expect(nodeLookOf(node('core.analytics.orders', 'something-new')).label).toBe('orders');
  });
});

describe('chipStyle', () => {
  const plain = nodeLookOf(node('core.analytics.orders', 'dbt-model'));
  const dormant = nodeLookOf(node('core.analytics.backfill', 'dbt-model', { dormant: true }));

  it('paints a node with no focus role in its look, with a solid border', () => {
    expect(chipStyle(plain, null)).toMatchObject({ background: '#fff', borderColor: '#d1d5db', borderStyle: 'solid' });
    expect(chipStyle(dormant, null)).toMatchObject({ background: '#f1f5f9', borderColor: '#94a3b8', color: '#475569' });
  });

  it('lets a focus role override the fill and the border', () => {
    expect(chipStyle(dormant, 'selected')).toMatchObject({ background: '#eef2ff', borderColor: '#6366f1', borderWidth: '2px' });
    expect(chipStyle(plain, 'parent')).toMatchObject({ background: '#eef2ff', borderColor: '#a5b4fc' });
    expect(chipStyle(plain, 'child')).toMatchObject({ background: '#f0fdf4', borderColor: '#86efac' });
    expect(chipStyle(dormant, 'dim')).toMatchObject({ background: '#fff', borderColor: '#e5e7eb', opacity: 0.2 });
  });
});
