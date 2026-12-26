// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import NodeTimesTable from '../../../src/client/performance/NodeTimesTable';
import type { NodeSystemMedians } from '../../../src/client/types';
import { nodeMedians, NODES } from '../fixtures/schedule-performance';
import { cellsOf, marksOf } from '../fixtures/table';

const table = (nodes: NodeSystemMedians[], runs = 14) =>
  render(<MemoryRouter><NodeTimesTable schedule="daily" nodes={nodes} runs={runs} /></MemoryRouter>);
const rows = () => screen.getAllByRole('row').slice(1);

describe('NodeTimesTable', () => {
  it('lists the median time of each node per system, in the order it is given', () => {
    table(NODES);
    expect(screen.getAllByRole('columnheader').map(head => head.textContent)).toEqual([
      'Node', 'Type', 'Succeeded in', 'Median total', 'continuo', 'Kubernetes', 'runtime', 'warehouse',
    ]);
    expect(rows().map(cellsOf)).toEqual([
      // Three of the five runs tell how the runtime splits up, and two do not.
      ['ordersshop · analytics', 'dbt-model', '5 of 14 runs', '48.300s', '2.920s (4 runs)', '3.380s',
        '6.400s (3 runs)41.000s (no breakdown, 2 runs)', '35.600s (3 runs)'],
      ['load_ratesshop · analytics', 'python-node', '1 of 14 runs', '12.000s', '0ms', '2.000s',
        '10.000s (no breakdown)', 'no breakdown'],
      ['brokenshop · analytics', 'dbt-model', '0 of 14 runs', '—', '—', '—', '—', '—'],
    ]);
  });

  it('links a node to its page', () => {
    table(NODES);
    expect(screen.getByRole('link', { name: 'orders' })).toHaveAttribute('href', '/node/shop.analytics.orders');
  });

  it('reads "—" for the type of a node whose release is not stored', () => {
    table([nodeMedians('orders', { node_type: '' })], 1);
    expect(cellsOf(rows()[0]).slice(1, 3)).toEqual(['—', '0 of 1 run']);
  });

  it('marks no node as slower, however long it takes', () => {
    const took = (value: number) => ({
      runs: 5, whole_milliseconds: { value, runs: 5 }, continuo_milliseconds: { value, runs: 5 },
      kubernetes_milliseconds: { value, runs: 5 }, runtime_milliseconds: { value, runs: 5 }, warehouse_milliseconds: { value, runs: 5 },
    });
    table([nodeMedians('slow', took(3_600_000)), nodeMedians('fast', took(10))]);
    const [slow, fast] = rows();
    expect(marksOf(slow)).toEqual(marksOf(fast));
  });
});
