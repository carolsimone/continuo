// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { RuntimeName } from '../../../src/client/attempt-stages/stages';
import type { TaskAttempt } from '../../../src/client/types';
import { anAttempt, ended, EVERY_STAGE_KNOWN, SEED_ENDED, telemetryOf, unknown } from '../fixtures/attempt-telemetry';
import KeptCard from '../fixtures/KeptCard';
import { aQuery, DBT_QUERIES, listOf, SEED_QUERIES, serveQueryLists } from '../fixtures/query-list';
import { cellsOf } from '../fixtures/table';

afterEach(() => { vi.unstubAllGlobals(); });

// openList opens the query list on the card of an attempt of task t1, whose main container started
// 5 seconds after the attempt unless a test gives another one.
function openList({ runtime, ...over }: Partial<TaskAttempt> & { runtime?: RuntimeName } = {}) {
  const attempt = anAttempt({ telemetry: EVERY_STAGE_KNOWN, ...over });
  const page = render(<KeptCard attempt={attempt} runtime={runtime} />);
  fireEvent.click(screen.getByRole('button', { name: `Queries of attempt ${attempt.attempt + 1}` }));
  return page;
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
    openList({ attempt: 2 });
    expect(await queries()).toEqual([
      ['#', 'Kind', 'Sent at', 'Took', '', 'Rows', 'Note'],
      ['2', 'CREATE', '8.640s', '34.000s', '', '1,204,331', '—'],
      ['3', 'SELECT', '42.701s', '1.349s', '', '—', 'failed'],
      ['1', 'SELECT', '7.100s', '251ms', '', '14', '—'],
      ['4', 'COMMIT', '44.100s', '<1ms', '', '—', '—'],
    ]);
    expect(asked).toEqual(['/api/attempts/t1/2/queries']);
  });

  it('says that nobody keeps the SQL', async () => {
    serveQueryLists(DBT_QUERIES);
    openList();
    expect(await screen.findByText('continuo never keeps the SQL of a query.')).toBeInTheDocument();
  });

  it('puts the queries in the order they were sent when a person asks for it, without reading them again', async () => {
    const asked = serveQueryLists(DBT_QUERIES);
    openList();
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
    openList();
    expect((await queries()).slice(1).map(([position]) => position)).toEqual(['2', '1', '3']);
  });

  it("names the table a query writes when the node's runtime names one, and has no column for notes nobody needs", async () => {
    serveQueryLists({
      ...DBT_QUERIES,
      queries: [aQuery(1, 'SELECT', 5, { rows: 0 }), aQuery(2, 'INSERT', 900, { table: 'analytics.daily_kpis', rows: 24_310 })],
    });
    openList();
    expect(await queries()).toEqual([
      ['#', 'Kind', 'Table', 'Sent at', 'Took', '', 'Rows'],
      ['2', 'INSERT', 'analytics.daily_kpis', '5.000s', '900ms', '', '24,310'],
      ['1', 'SELECT', '—', '5.000s', '5ms', '', '0'],
    ]);
  });

  it('adds the queries up per kind, the kind that took longest first', async () => {
    serveQueryLists(DBT_QUERIES);
    openList();
    expect(await totals()).toEqual([
      ['Kind', 'Queries', 'Took', 'Rows'],
      ['CREATE', '1', '34.000s', '1,204,331'],
      ['SELECT', '2', '1.600s', '14'],
      ['COMMIT', '1', '<1ms', '—'],
    ]);
  });

  it('says that the list holds only the slowest of more queries', async () => {
    serveQueryLists({ ...DBT_QUERIES, total_count: 3_120 });
    const { unmount } = openList();
    expect(await screen.findByText('4 of 3,120 queries shown: the slowest')).toBeInTheDocument();
    unmount();
    serveQueryLists(DBT_QUERIES);
    openList();
    await queries();
    expect(screen.queryByText(/queries shown/)).toBeNull();
  });

  it.each([
    ['lost', 'The query list did not reach continuo, for example because the worker restarted. Only the numbers per kind did.'],
    ['deleted', 'The query list was deleted: it was older than this install keeps query lists. The numbers per kind stay.'],
  ] as const)('says that a list was %s, and still adds the queries up', async (state, why) => {
    serveQueryLists({ ...DBT_QUERIES, state, queries: [] });
    openList();
    expect(await screen.findByText(why)).toBeInTheDocument();
    expect(await totals()).toHaveLength(4);
    expect(screen.queryByRole('table', { name: 'Queries' })).toBeNull();
    expect(screen.queryByLabelText('Order')).toBeNull();
  });

  it('says that it reads the list, and that it could not', async () => {
    serveQueryLists('fails');
    openList();
    expect(screen.getByText('Reading the queries…')).toBeInTheDocument();
    expect(await screen.findByText('Could not read the queries of this attempt. Close the list and open it again to retry.'))
      .toBeInTheDocument();
    expect(screen.queryByText('Reading the queries…')).toBeNull();
    expect(screen.queryByRole('table')).toBeNull();
  });

  describe('draws the queries in the time from the first one sent to the last answer', () => {
    // How each query is drawn: its position, what its parts are, and where each starts and ends in
    // milliseconds of the time the seed's queries took, 1269.145.
    const steps = async () => (await screen.findAllByRole('row')).flatMap((row) => {
      const step = row.querySelector('td [role="img"]');
      if (!step) return [];
      const parts = Array.from(step.querySelectorAll<HTMLElement>('span'), (part) => {
        const [start, length] = [part.style.left, part.style.width].map(share => Number.parseFloat(share) * 12.69145);
        return [part.title, Math.round(start), Math.round(start + length)];
      });
      expect(step).toHaveAccessibleName(parts.map(([what]) => what).join('; '));
      return [[row.children[0].textContent, ...parts]];
    });
    const IN_ORDER = [
      ['1', ['SELECT 42ms', 0, 42]],
      ['2', ['dbt 105ms', 42, 147], ['SELECT 23ms', 147, 170]],
      ['3', ['dbt 40ms', 170, 210], ['SELECT 32ms', 210, 242]],
      ['4', ['dbt 19ms', 242, 262], ['COMMIT 3ms', 262, 264]],
      ['5', ['dbt 138ms', 264, 402], ['DROP 19ms', 402, 422]],
      ['6', ['dbt 20ms', 422, 442], ['CREATE 5ms', 442, 447]],
      ['7', ['dbt 661ms', 447, 1_108], ['INSERT 42ms', 1_108, 1_150]],
      ['8', ['dbt 57ms', 1_150, 1_207], ['COMMIT 15ms', 1_207, 1_222]],
      ['9', ['dbt 21ms', 1_222, 1_243], ['COMMIT 26ms', 1_243, 1_269]],
    ];

    it('each after the time before it in which none waited, as a staircase, at the same places in both orders', async () => {
      serveQueryLists(SEED_QUERIES);
      openList({ telemetry: SEED_ENDED });
      fireEvent.change(await screen.findByLabelText('Order'), { target: { value: 'sent' } });
      expect(await steps()).toEqual(IN_ORDER);
      expect((await queries()).slice(1).map(row => row.slice(1, 4))).toEqual([
        ['SELECT', '23.465s', '42ms'], ['SELECT', '23.612s', '23ms'], ['SELECT', '23.675s', '32ms'], ['COMMIT', '23.727s', '3ms'],
        ['DROP', '23.868s', '19ms'], ['CREATE', '23.907s', '5ms'], ['INSERT', '24.574s', '42ms'], ['COMMIT', '24.673s', '15ms'],
        ['COMMIT', '24.709s', '26ms'],
      ]);

      fireEvent.change(screen.getByLabelText('Order'), { target: { value: 'slowest' } });
      const slowestFirst = await steps();
      expect(slowestFirst.map(([position]) => position)).toEqual(['1', '7', '3', '9', '2', '5', '8', '6', '4']);
      expect([...slowestFirst].sort()).toEqual(IN_ORDER);
    });

    it('with no time of dbt before a query sent while another one waited', async () => {
      serveQueryLists(listOf([
        aQuery(1, 'SELECT', 500, { sent_after_milliseconds: 0 }), aQuery(2, 'SELECT', 100, { sent_after_milliseconds: 200 }),
        aQuery(3, 'SELECT', 300, { sent_after_milliseconds: 550 }),
      ]));
      openList({ telemetry: SEED_ENDED });
      fireEvent.change(await screen.findByLabelText('Order'), { target: { value: 'sent' } });
      expect((await steps()).map(step => step.slice(1).map(([what]) => what)))
        .toEqual([['SELECT 500ms'], ['SELECT 100ms'], ['dbt 50ms', 'SELECT 300ms']]);
    });

    it('also of an attempt whose end nobody saw, of which nobody knows how long its queries waited together', async () => {
      serveQueryLists(listOf([
        aQuery(1, 'SELECT', 100, { sent_after_milliseconds: 200, before_code_start: true }),
        aQuery(2, 'SELECT', 200, { sent_after_milliseconds: 900 }), aQuery(3, 'SELECT', 500, { sent_after_milliseconds: 2_000 }),
      ]));
      openList({ telemetry: telemetryOf([
        ended('kubernetes_start', 1_000), ended('runtime_start', 300), unknown('warehouse_time'), unknown('runtime_work'), unknown('continuo_end'),
      ], 9_000, { end_recorded_at: null, query_count: 3 }) });
      fireEvent.change(await screen.findByLabelText('Order'), { target: { value: 'sent' } });
      expect((await steps()).map(step => step.slice(1).map(([what]) => what))).toEqual([
        ['SELECT 100ms'], ['dbt and warehouse 600ms', 'SELECT 200ms'], ['dbt and warehouse 900ms', 'SELECT 500ms'],
      ]);
    });

    it('with the time between them neither as dbt nor as the warehouse when the list lacks some', async () => {
      serveQueryLists({ ...SEED_QUERIES, total_count: 312 });
      const { container } = openList({ telemetry: SEED_ENDED });
      const names = (await steps()).flatMap(([, ...parts]) => parts.map(([what]) => what)).filter(what => !/^[A-Z]+ /.test(what as string));
      expect(names).toHaveLength(8);
      for (const name of names) expect(name).toMatch(/^dbt and warehouse \d+ms$/);
      expect(container.querySelectorAll('.query-steps .stage-part--no-breakdown')).toHaveLength(8);
      expect(container.querySelectorAll('.query-steps .stage-part--runtime')).toHaveLength(0);
    });

    // The words over the steps: round times, and where the node's code started.
    const head = async () => Array.from(
      (await screen.findByRole('columnheader', { name: 'When' })).querySelectorAll<HTMLElement>('.axis-tick'), label => label.textContent,
    );
    const lines = (container: HTMLElement) => Array.from(
      container.querySelectorAll<HTMLElement>('.query-steps__model'), line => Math.round(Number.parseFloat(line.style.left) * 12.69145),
    );

    it('under round times of the attempt, with a line through all of them where the model started', async () => {
      serveQueryLists(SEED_QUERIES);
      const { container } = openList({ telemetry: SEED_ENDED });
      expect(await head()).toEqual(['23.5s', '24s', '24.5s', 'model starts']);
      // 292.3 milliseconds after the first query.
      expect(lines(container)).toEqual(Array(9).fill(292));
    });

    it.each([
      ['never started', null, 6_081, 0],
      ['started before the first query', false, 1_000, 5_081],
      ['started after the last answer', true, 6_000, 81],
    ])('without that line when the code %s', async (_when, before, start, work) => {
      serveQueryLists({ ...SEED_QUERIES, queries: SEED_QUERIES.queries.map(q => ({ ...q, before_code_start: before !== false })) });
      const { container } = openList({ telemetry: telemetryOf([
        ended('kubernetes_start', 19_056), ended('runtime_start', start), ended('warehouse_time', 207),
        ...(before === null ? [] : [ended('runtime_work', work)]), ended('continuo_end', 2_800),
      ], 28_144, { query_count: 9 }) });
      expect(await head()).toEqual(['23.5s', '24s', '24.5s']);
      expect(lines(container)).toEqual([]);
    });

    it('not at all when nobody knows where the runtime starts, and says no moment either', async () => {
      serveQueryLists(SEED_QUERIES);
      openList({ telemetry: telemetryOf([
        unknown('kubernetes_wait'), ended('kubernetes_start', 4_217), ...SEED_ENDED.stages.slice(4, 7), unknown('continuo_end'),
      ], 28_144, { end_recorded_at: null, query_count: 9 }) });
      expect((await queries())[0]).toEqual(['#', 'Kind', 'Sent at', 'Took', 'Rows']);
      expect((await queries())[1]).toEqual(['1', 'SELECT', '—', '42ms', '138']);
    });
  });

  it('reads a list that could not be read again once it is opened again', async () => {
    const asked = serveQueryLists('fails', SEED_QUERIES);
    openList({ telemetry: SEED_ENDED });
    expect(await screen.findByText(/^Could not read the queries of this attempt\./)).toBeInTheDocument();
    const button = screen.getByRole('button', { name: 'Queries of attempt 1' });
    fireEvent.click(button);
    fireEvent.click(button);
    expect(await screen.findByRole('table', { name: 'Queries' })).toBeInTheDocument();
    expect(asked).toHaveLength(2);
  });
});
