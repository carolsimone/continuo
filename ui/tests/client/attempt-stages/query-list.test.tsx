// @vitest-environment jsdom
import { useState } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import QueryList from '../../../src/client/attempt-stages/QueryList';
import type { OpenQueryList } from '../../../src/client/attempt-stages/useOpenAttempts';
import { aQuery, DBT_QUERIES, serveQueryLists } from '../fixtures/query-list';
import { cellsOf } from '../fixtures/table';

afterEach(() => { vi.unstubAllGlobals(); });

// The query list of an attempt of task t1, kept above it as a page keeps it.
function List({ attempt = 0 }: { attempt?: number }) {
  const [list, setList] = useState<OpenQueryList>({ order: 'slowest' });
  return (
    <QueryList taskId="t1" attempt={attempt} list={list} onChange={(changed) => setList((prev) => ({ ...prev, ...changed }))} />
  );
}

// What a table says, its head first.
const tableOf = async (name: string) => (
  Array.from((await screen.findByRole('table', { name })).querySelectorAll('tr'), cellsOf)
);
const queries = () => tableOf('Queries');
const totals = () => tableOf('Queries per kind');

describe('QueryList', () => {
  it('lists the queries of an attempt, the slowest first, with when each was sent, its time and its rows', async () => {
    const asked = serveQueryLists(DBT_QUERIES);
    render(<List attempt={2} />);
    expect(await queries()).toEqual([
      ['#', 'Kind', 'At', 'Time', 'Rows', 'Note'],
      ['2', 'CREATE', '+3.140s', '34.000s', '1,204,331', '—'],
      ['3', 'SELECT', '+37.201s', '1.349s', '—', 'failed'],
      ['1', 'SELECT', '+2.100s', '251ms', '14', 'before the model started'],
      ['4', 'COMMIT', '+38.600s', '<1ms', '—', '—'],
    ]);
    expect(asked).toEqual(['/api/attempts/t1/2/queries']);
  });

  it('says what "At" counts from, and that nobody keeps the SQL', async () => {
    serveQueryLists(DBT_QUERIES);
    render(<List />);
    expect(await screen.findByText('At counts from the start of the main container. continuo never keeps the SQL of a query.'))
      .toBeInTheDocument();
  });

  it('puts the queries in the order they were sent when a person asks for it, without reading them again', async () => {
    const asked = serveQueryLists(DBT_QUERIES);
    render(<List />);
    const order = await screen.findByLabelText('Order');
    const positions = async () => (await queries()).slice(1).map(([position]) => position);
    await userEvent.selectOptions(order, 'As sent');
    expect(await positions()).toEqual(['1', '2', '3', '4']);
    await userEvent.selectOptions(order, 'Slowest first');
    expect(await positions()).toEqual(['2', '3', '1', '4']);
    expect(asked).toHaveLength(1);
  });

  it('keeps queries that took equally long in the order they were sent', async () => {
    serveQueryLists({ ...DBT_QUERIES, queries: [aQuery(1, 'SELECT', 5), aQuery(2, 'SELECT', 9), aQuery(3, 'SELECT', 5)] });
    render(<List />);
    expect((await queries()).slice(1).map(([position]) => position)).toEqual(['2', '1', '3']);
  });

  it("names the table a query writes when the node's runtime names one, and has no column for notes nobody needs", async () => {
    serveQueryLists({
      ...DBT_QUERIES,
      queries: [aQuery(1, 'SELECT', 5, { rows: 0 }), aQuery(2, 'INSERT', 900, { table: 'analytics.daily_kpis', rows: 24_310 })],
    });
    render(<List />);
    expect(await queries()).toEqual([
      ['#', 'Kind', 'Table', 'At', 'Time', 'Rows'],
      ['2', 'INSERT', 'analytics.daily_kpis', '+0ms', '900ms', '24,310'],
      ['1', 'SELECT', '—', '+0ms', '5ms', '0'],
    ]);
  });

  it('adds the queries up per kind, the kind that took longest first', async () => {
    serveQueryLists(DBT_QUERIES);
    render(<List />);
    expect(await totals()).toEqual([
      ['Kind', 'Queries', 'Time', 'Rows'],
      ['CREATE', '1', '34.000s', '1,204,331'],
      ['SELECT', '2', '1.600s', '14'],
      ['COMMIT', '1', '<1ms', '—'],
    ]);
  });

  it('says that the list holds only the slowest of more queries', async () => {
    serveQueryLists({ ...DBT_QUERIES, total_count: 3_120 });
    const { unmount } = render(<List />);
    expect(await screen.findByText('4 of 3,120 queries shown: the slowest')).toBeInTheDocument();
    unmount();
    serveQueryLists(DBT_QUERIES);
    render(<List />);
    await queries();
    expect(screen.queryByText(/queries shown/)).toBeNull();
  });

  it.each([
    ['lost', 'The query list did not reach continuo, for example because the worker restarted. Only the numbers per kind did.'],
    ['deleted', 'The query list was deleted: it was older than this install keeps query lists. The numbers per kind stay.'],
  ] as const)('says that a list was %s, and still adds the queries up', async (state, why) => {
    serveQueryLists({ ...DBT_QUERIES, state, queries: [] });
    render(<List />);
    expect(await screen.findByText(why)).toBeInTheDocument();
    expect(await totals()).toHaveLength(4);
    expect(screen.queryByRole('table', { name: 'Queries' })).toBeNull();
    expect(screen.queryByLabelText('Order')).toBeNull();
  });

  it('says that it reads the list, and that it could not', async () => {
    serveQueryLists('fails');
    render(<List />);
    expect(screen.getByText('Reading the queries…')).toBeInTheDocument();
    expect(await screen.findByText('Could not read the queries of this attempt. Close the list and open it again to retry.'))
      .toBeInTheDocument();
    expect(screen.queryByText('Reading the queries…')).toBeNull();
    expect(screen.queryByRole('table')).toBeNull();
  });
});
