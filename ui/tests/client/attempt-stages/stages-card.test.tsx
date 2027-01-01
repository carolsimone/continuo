// @vitest-environment jsdom
import { afterEach, describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { withLiveNumbers } from '../../../src/client/attempt-stages/live-numbers';
import StagesCard from '../../../src/client/attempt-stages/StagesCard';
import type { RuntimeName } from '../../../src/client/attempt-stages/stages';
import type { OpenTask } from '../../../src/client/attempt-stages/useOpenAttempts';
import type { LiveTelemetry, NodeMedians, TaskAttempt } from '../../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, END_NOT_RECORDED, END_UNSEEN, ended, EVERY_STAGE_KNOWN, IN_CONTINUO_END,
  IN_KUBERNETES_START, IN_RUNTIME, LIVE_NO_BREAKDOWN, LIVE_NUMBERS, MEDIANS, NEVER_STARTED, NO_BREAKDOWN, NOTHING_KEPT,
  SEED_ENDED, telemetryOf, unknown,
} from '../fixtures/attempt-telemetry';
import KeptCard from '../fixtures/KeptCard';
import { aQuery, DBT_QUERIES, listOf, SEED_QUERIES, serveQueryLists } from '../fixtures/query-list';
import { cellsOf } from '../fixtures/table';

afterEach(() => { vi.unstubAllGlobals(); });

// The card of an attempt, of a dbt node unless a test says otherwise, whose task has a
// continuo lease wait. Its queries were read, and their list is closed, unless a test says
// otherwise.
const card = (
  over: Partial<TaskAttempt>, open: Partial<OpenTask> = {}, runtime: RuntimeName = 'dbt', medians?: NodeMedians,
) => (
  <StagesCard
    medians={medians}
    attempt={anAttempt(over)}
    taskHasContinuoLeaseWait
    runtime={runtime}
    open={{
      cards: new Set([0]), queryLists: new Map(), answers: new Map([[0, DBT_QUERIES]]),
      toggleCard: () => {}, toggleQueryList: () => {}, orderQueryList: () => {}, keepAnswer: () => {}, ...open,
    }}
  />
);
const QUERIES_OPEN: Partial<OpenTask> = { queryLists: new Map([[0, 'slowest']]) };

// Each line of the card: its stage, its time and the note in the place of its bar.
const rows = () => screen.getAllByRole('listitem').map(item => cellsOf(item.querySelector('.stage-row')!));
// Where a stage's bar starts and how long it is, on the axis of the whole time.
const barOf = (stage: string) => {
  const bar = within(screen.getByRole('list')).getByTitle(new RegExp(`^${stage} `));
  return [bar.style.left, bar.style.width];
};
// Every bar on a stage's line, as [what it is, start, end] in milliseconds of a whole time.
const barsOf = (stage: string, whole: number) => {
  const line = screen.getByText(stage).closest('.stage-row')!;
  return Array.from(line.querySelectorAll<HTMLElement>('.stage-row__bar'), (bar) => {
    const [start, length] = [bar.style.left, bar.style.width].map(part => (Number.parseFloat(part) * whole) / 100);
    return [bar.title, Math.round(start), Math.round(start + length)];
  });
};

describe('StagesCard', () => {
  it('lists every stage of an attempt, in the order they happened, with its time and where its pod ran', () => {
    const { container } = render(card({ telemetry: EVERY_STAGE_KNOWN }));
    expect(rows()).toEqual([
      ['continuo lease wait', '1.500s', ''],
      ['continuo wait', '120ms', ''],
      ['Kubernetes wait', '400ms', ''],
      ['Kubernetes start', '2.980s', ''],
      ['dbt start', '3.100s', ''],
      ['warehouse time · 312 queries', '35.600s', ''],
      ['dbt work', '3.300s', ''],
      ['continuo end', '1.300s', ''],
    ]);
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 1 · 48.300s');
    expect(container.querySelector('.stages-card__where')?.textContent)
      .toBe('pod orders-t1-x7k2m · machine machine-1 · CPU time 6.412s · memory peak 393.8 MiB of 1 GiB');
  });

  it('says that nobody measured what an attempt used, and never 0 for it', () => {
    const { container, rerender } = render(card({ telemetry: NOTHING_KEPT }));
    const used = () => container.querySelector('.stages-card__where')!.textContent!.split(' · ').slice(2);
    expect(used()).toEqual(['CPU time not measured', 'memory peak not measured']);
    rerender(card({ telemetry: END_UNSEEN }));
    expect(used()).toEqual(['CPU time not measured', 'memory peak not measured']);
    rerender(card({ telemetry: { ...EVERY_STAGE_KNOWN, cpu_time_milliseconds: 0 } }));
    expect(used()).toEqual(['CPU time 0ms', 'memory peak 393.8 MiB of 1 GiB']);
  });

  it('shows the memory peak alone when nobody told the memory limit, and no limit without a peak', () => {
    const { container, rerender } = render(card({ telemetry: { ...EVERY_STAGE_KNOWN, memory_limit_bytes: null } }));
    const peak = () => container.querySelector('.stages-card__where')!.textContent!.split(' · ').at(-1);
    expect(peak()).toBe('memory peak 393.8 MiB');
    rerender(card({ telemetry: { ...EVERY_STAGE_KNOWN, memory_peak_bytes: null } }));
    expect(peak()).toBe('memory peak not measured');
  });

  it('shows the memory peak alone when a server of an earlier version answers without the memory limit', () => {
    const { memory_limit_bytes: _, ...ended } = EVERY_STAGE_KNOWN;
    const { container } = render(card({ telemetry: ended }));
    expect(container.querySelector('.stages-card__where')!.textContent!.split(' · ').at(-1)).toBe('memory peak 393.8 MiB');
  });

  it('says nothing of what an attempt used while it goes on, and when its main container never started', () => {
    const { container, rerender } = render(card({ status: 'running', telemetry: IN_RUNTIME }));
    const where = () => container.querySelector('.stages-card__where')!.textContent;
    expect(where()).toBe('pod orders-t1-r1-b9q4z · machine machine-2');
    rerender(card({ status: 'failed', telemetry: NEVER_STARTED }));
    expect(where()).toBe('pod orders-t1-x7k2m · machine machine-1');
  });

  it('draws each stage where it happened in the whole time', () => {
    const telemetry = telemetryOf([
      ended('continuo_wait', 1_000), ended('kubernetes_wait', 0), ended('kubernetes_start', 3_000),
      ended('runtime_start', 2_000), ended('warehouse_time', 3_000), ended('runtime_work', 0), ended('continuo_end', 1_000),
    ], 10_000, { query_count: 1 });
    const oneQuery = listOf([aQuery(1, 'SELECT', 3_000, { sent_after_milliseconds: 2_000, before_code_start: true })]);
    const { container } = render(card({ telemetry }, { answers: new Map([[0, oneQuery]]) }));
    expect(barOf('continuo wait')).toEqual(['0%', '10%']);
    expect(barOf('Kubernetes start')).toEqual(['10%', '30%']);
    expect(barOf('dbt start')).toEqual(['40%', '20%']);
    expect(barOf('warehouse time')).toEqual(['60%', '30%']);
    expect(barOf('continuo end')).toEqual(['90%', '10%']);
    // A stage that took no time has no bar, and says 0ms.
    expect(rows()[1]).toEqual(['Kubernetes wait', '0ms', '']);
    expect(screen.queryByTitle(/^Kubernetes wait/)).toBeNull();
    expect(Array.from(container.querySelectorAll('.stages-axis__ticks .axis-tick'), t => t.textContent)).toEqual(['0', '2s', '4s', '6s', '8s', '10s']);
  });

  it('marks the stage a running attempt is in, and gives a later attempt no continuo lease wait', () => {
    const { container } = render(card({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START }));
    expect(rows()).toEqual([
      ['continuo lease wait', '—', 'first attempt only'],
      ['continuo wait', '90ms', ''],
      ['Kubernetes wait', '1.910s', ''],
      ['Kubernetes start', '7.000s so far', ''],
    ]);
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 2 · 9.000s so far');
    expect(Array.from(container.querySelectorAll('[aria-current="step"] .stage-row__name'), name => name.textContent))
      .toEqual(['Kubernetes start']);
    expect(container.querySelectorAll('.stage-part--current')).toHaveLength(1);
  });

  it('marks a runtime that is one part "no breakdown" when nobody told how it splits', () => {
    const { rerender } = render(card({ telemetry: NO_BREAKDOWN }));
    expect(rows()[4]).toEqual(['dbt (no breakdown)', '42.000s', '']);
    expect(screen.getByTitle('dbt (no breakdown) 42.000s')).toHaveClass('stage-part--no-breakdown');
    // While the attempt goes on the split can still come, also when its runtime has exited: it
    // comes with the end of the attempt.
    rerender(card({ attempt: 1, status: 'running', telemetry: IN_RUNTIME }));
    expect(rows()[4]).toEqual(['dbt (no breakdown yet)', '12.000s so far', '']);
    rerender(card({ attempt: 1, status: 'running', telemetry: IN_CONTINUO_END }));
    expect(rows().slice(4)).toEqual([['dbt (no breakdown yet)', '42.000s', ''], ['continuo end', '4.000s so far', '']]);
    expect(screen.getByTitle('dbt (no breakdown yet) 42.000s')).toBeInTheDocument();
  });

  it('opens the queries of the attempt under the line of its warehouse time', async () => {
    serveQueryLists(DBT_QUERIES);
    const { container } = render(<KeptCard attempt={anAttempt({ telemetry: EVERY_STAGE_KNOWN })} />);
    const button = screen.getByRole('button', { name: 'Queries of attempt 1' });
    const line = button.closest('.stage-row')!;
    expect(cellsOf(line)[0]).toBe('warehouse time · 312 queries');
    expect(button).toHaveAttribute('aria-expanded', 'false');
    expect(container.querySelector('.query-list')).toBeNull();
    // The whole line opens it, and the button in it only once.
    fireEvent.click(line);
    expect(button).toHaveAttribute('aria-expanded', 'true');
    expect(within(line.closest('li')!).getByText('Reading the queries…')).toBeInTheDocument();
    expect(await within(line.closest('li')!).findByRole('table', { name: 'Queries' })).toBeInTheDocument();
    fireEvent.click(button);
    expect(button).toHaveAttribute('aria-expanded', 'false');
    expect(container.querySelector('.query-list')).toBeNull();
  });

  describe('draws the runtime where it happened', () => {
    const WHOLE = SEED_ENDED.whole_milliseconds;
    const seed = (over: Partial<TaskAttempt> = {}) => <KeptCard attempt={anAttempt({ telemetry: SEED_ENDED, ...over })} />;
    const lengthOf = (bars: (string | number)[][]) => bars.reduce((sum, [, start, end]) => sum + Number(end) - Number(start), 0);
    const warehouseBars = () => barsOf('warehouse time', WHOLE);
    const legendOf = (container: HTMLElement) =>
      Array.from(container.querySelectorAll('.systems-legend .system-name'), name => name.textContent);

    it('with a hole in its start and its work where a query waited, and a mark for each query', async () => {
      serveQueryLists(SEED_QUERIES);
      const { container } = render(seed());
      await waitFor(() => expect(warehouseBars()).toHaveLength(9));
      expect(barsOf('dbt start', WHOLE)).toEqual([
        ['dbt start 4.601s', 19_056, 23_465], ['dbt start 4.601s', 23_507, 23_612], ['dbt start 4.601s', 23_635, 23_675],
        ['dbt start 4.601s', 23_707, 23_727], ['dbt start 4.601s', 23_730, 23_758],
      ]);
      const work = barsOf('dbt work', WHOLE);
      expect(work).toContainEqual(['dbt work 1.480s', 23_912, 24_574]);
      expect([work[0][1], work.at(-1)![2]]).toEqual([23_758, 25_344]);
      expect(barsOf('continuo end', WHOLE)).toEqual([['continuo end 2.800s', 25_344, 28_144]]);
      // The bars of a stage add up to the time beside its name, but for what each was rounded by.
      for (const [stage, time] of [['dbt start', 4_601], ['warehouse time', 207], ['dbt work', 1_480]] as const) {
        expect(Math.abs(lengthOf(barsOf(stage, WHOLE)) - time)).toBeLessThanOrEqual(5);
      }
      expect(rows().slice(4, 7)).toEqual([
        ['dbt start', '4.601s', ''], ['warehouse time · 9 queries', '207ms', ''], ['dbt work', '1.480s', ''],
      ]);
      expect(container.querySelector('.stage-part--no-breakdown')).toBeNull();
    });

    it('with its times at once, and its places once the queries were read, which takes one request', async () => {
      const asked = serveQueryLists(SEED_QUERIES);
      render(seed());
      expect(rows()[5]).toEqual(['warehouse time · 9 queries', '207ms', '']);
      for (const stage of ['dbt start', 'warehouse time', 'dbt work']) expect(barsOf(stage, WHOLE)).toEqual([]);
      expect(barsOf('Kubernetes start', WHOLE)).toHaveLength(1);

      await waitFor(() => expect(barsOf('dbt start', WHOLE)).toHaveLength(5));
      const button = screen.getByRole('button', { name: 'Queries of attempt 1' });
      fireEvent.click(button);
      expect(screen.getByRole('table', { name: 'Queries' })).toBeInTheDocument();
      fireEvent.click(button);
      fireEvent.click(button);
      expect(asked).toEqual(['/api/attempts/t1/0/queries']);
    });

    it.each([
      ['was deleted', { ...SEED_QUERIES, state: 'deleted' as const, queries: [] }],
      ['was lost', { ...SEED_QUERIES, state: 'lost' as const, queries: [] }],
      ['could not be read', 'fails' as const],
    ])('with no bar for the warehouse time, and its start and its work as dbt and warehouse, when the query list %s', async (_what, answer) => {
      serveQueryLists(answer);
      const { container } = render(seed());
      // Until the answer is there, the legend names no colour the card may not need.
      expect(legendOf(container)).toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse']);
      await waitFor(() => expect(barsOf('dbt start', WHOLE)).toEqual([['dbt and warehouse 4.702s', 19_056, 23_758]]));
      expect(barsOf('dbt work', WHOLE)).toEqual([['dbt and warehouse 1.586s', 23_758, 25_344]]);
      expect(container.querySelectorAll('.stage-row__bar.stage-part--no-breakdown')).toHaveLength(2);
      expect(container.querySelectorAll('.stage-row__bar.stage-part--runtime')).toHaveLength(0);
      expect(legendOf(container)).toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse', 'dbt and warehouse']);
      expect(warehouseBars()).toEqual([]);
      expect(rows()[5]).toEqual(['warehouse time · 9 queries', '207ms', '']);
    });

    it('with the time between the queries neither as dbt nor as the warehouse when the list lacks some of them', async () => {
      serveQueryLists({ ...SEED_QUERIES, total_count: 312 });
      const { container } = render(seed());
      await waitFor(() => expect(warehouseBars()).toHaveLength(9));
      const start = barsOf('dbt start', WHOLE);
      expect(start[0]).toEqual(['dbt and warehouse 4.409s', 19_056, 23_465]);
      for (const [name] of [...start, ...barsOf('dbt work', WHOLE)]) expect(name).toMatch(/^dbt and warehouse /);
      expect(warehouseBars()[0][0]).toBe('warehouse time 207ms');
      expect(container.querySelectorAll('.stage-row__bar.stage-part--runtime')).toHaveLength(0);
      expect(container.querySelectorAll('.stage-row__bar.stage-part--no-breakdown')).toHaveLength(11);
      // The legend has the colour of that time.
      expect(legendOf(container)).toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse', 'dbt and warehouse']);
    });

    it('with the name of the runtime of a Python node', async () => {
      serveQueryLists({ ...SEED_QUERIES, total_count: 312 });
      render(<KeptCard attempt={anAttempt({ telemetry: SEED_ENDED })} runtime="Python" />);
      await waitFor(() => expect(barsOf('Python start', WHOLE)[0][0]).toBe('Python and warehouse 4.409s'));
    });

    it('asks nothing of an attempt that sent no query', () => {
      const asked = serveQueryLists('fails');
      const telemetry = {
        ...SEED_ENDED, query_count: 0,
        stages: SEED_ENDED.stages.map(s => (s.stage === 'warehouse_time' ? ended('warehouse_time', 0) : s)), whole_milliseconds: WHOLE - 207,
      };
      render(seed({ telemetry }));
      expect(barsOf('dbt start', WHOLE - 207)).toEqual([['dbt start 4.601s', 19_056, 23_657]]);
      expect(barsOf('dbt work', WHOLE - 207)).toEqual([['dbt work 1.480s', 23_657, 25_137]]);
      expect(asked).toEqual([]);
    });
  });

  it('has no queries to open when the attempt sent none or nothing is known of them', () => {
    const { container, rerender } = render(card({ telemetry: { ...EVERY_STAGE_KNOWN, query_count: 1 } }));
    expect(rows()[5][0]).toBe('warehouse time · 1 query');
    rerender(card({ telemetry: { ...EVERY_STAGE_KNOWN, query_count: 0 } }, QUERIES_OPEN));
    expect(rows()[5][0]).toBe('warehouse time');
    expect(screen.queryByRole('button')).toBeNull();
    rerender(card({ telemetry: NO_BREAKDOWN }, QUERIES_OPEN));
    expect(screen.queryByRole('button')).toBeNull();
    expect(container.querySelector('.query-list')).toBeNull();
  });

  describe('while the pod of the attempt tells its live numbers', () => {
    // A second attempt whose runtime goes on, with what its pod tells.
    const live = (over: Partial<LiveTelemetry> = {}): Partial<TaskAttempt> =>
      withLiveNumbers(anAttempt({ attempt: 1, status: 'running', telemetry: IN_RUNTIME }), { ...LIVE_NUMBERS, ...over });
    const SECOND_OPEN: Partial<OpenTask> = { queryLists: new Map([[1, 'slowest']]) };
    // What the attempt uses now, as the places of the line say it, without the time it was read at.
    const now = (container: HTMLElement) => {
      const line = container.querySelector('.stages-card__live')?.cloneNode(true) as Element | undefined;
      line?.querySelector('time')?.remove();
      return Array.from(line?.children ?? [], place => place.textContent);
    };

    it('says the stage it is in, what it uses, and which query it waits for', () => {
      const { container, rerender } = render(card(live()));
      expect(rows().slice(4)).toEqual([
        ['dbt start', '3.100s', ''],
        ['warehouse time · 1 query', '10.051s so far', ''],
        ['dbt work', '849ms', ''],
      ]);
      expect(Array.from(container.querySelectorAll('[aria-current="step"] .stage-row__time'), time => time.textContent))
        .toEqual(['10.051s so far']);
      expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 2 · 23.000s so far');
      expect(now(container)).toEqual([
        'memory now 640.0 MiB', 'memory peak so far 671.0 MiB of 2 GiB', 'CPU so far 2.310s', 'read at ', 'query 2 (CREATE) running 9.800s',
      ]);
      const readAt = container.querySelector('.stages-card__live time');
      expect(readAt).toHaveAttribute('datetime', '2026-12-26T06:09:10.000Z');
      expect(readAt?.textContent).toMatch(/\d:09:10/);
      expect(container.querySelector('.stages-card__where')?.textContent).toBe('pod orders-t1-r1-b9q4z · machine machine-2');

      // The place of the query it waits for stays while none waits.
      rerender(card(live({ stage: 'runtime_work', waiting: null })));
      expect(now(container).slice(3)).toEqual(['read at ', '']);
    });

    it('shows the memory peak so far alone when nobody told the memory limit, or the server leaves it out', () => {
      const { memory_limit_bytes: _, ...withoutLimit } = IN_RUNTIME;
      for (const telemetry of [{ ...IN_RUNTIME, memory_limit_bytes: null }, withoutLimit]) {
        const { container, unmount } = render(card(withLiveNumbers(anAttempt({ attempt: 1, status: 'running', telemetry }), LIVE_NUMBERS)));
        expect(now(container)[1]).toBe('memory peak so far 671.0 MiB');
        unmount();
      }
    });

    it('says that nobody measured what it uses, and never 0 for it', () => {
      const { container } = render(card(live({
        ...LIVE_NO_BREAKDOWN, memory_bytes: null, memory_peak_bytes: null, cpu_time_milliseconds: null,
      })));
      expect(rows()[4]).toEqual(['dbt (no breakdown yet)', '12.000s so far', '']);
      expect(now(container)).toEqual([
        'memory now not measured', 'memory peak so far not measured', 'CPU so far not measured', 'read at ', '',
      ]);
    });

    it('lists the queries that ended so far, which it does not read from the server', () => {
      const asked = serveQueryLists('fails');
      const { container, rerender } = render(card(live(), SECOND_OPEN));
      const listed = () => within(screen.getByRole('table', { name: 'Queries' })).getAllByRole('row').slice(1).map(row => cellsOf(row).slice(0, 2));
      expect(listed()).toEqual([['1', 'SELECT']]);
      expect(container.querySelector('.query-list')?.textContent).toContain('A query is listed once it has ended.');

      rerender(card(live({
        queries: [...LIVE_NUMBERS.queries, aQuery(2, 'CREATE', 34_000)],
        query_totals: [...LIVE_NUMBERS.query_totals, { kind: 'CREATE', count: 1, milliseconds: 34_000, rows: null }],
      }), SECOND_OPEN));
      expect(listed()).toEqual([['2', 'CREATE'], ['1', 'SELECT']]);
      expect(rows()[5][0]).toBe('warehouse time · 2 queries');
      expect(asked).toEqual([]);
    });

    it('draws the queries as they end, and the one that waits now, which goes on', () => {
      const { container, rerender } = render(card(live()));
      expect(barsOf('warehouse time', 23_000)).toEqual([
        ['warehouse time 10.051s so far', 11_100, 11_351], ['warehouse time 10.051s so far', 13_200, 23_000],
      ]);
      expect(barsOf('dbt start', 23_000).map(([, ...at]) => at)).toEqual([[9_000, 11_100], [11_351, 12_351]]);
      expect(barsOf('dbt work', 23_000).map(([, ...at]) => at)).toEqual([[12_351, 13_200]]);
      const pulsing = () => Array.from(container.querySelectorAll<HTMLElement>('.stage-part--current'), bar => bar.title);
      expect(pulsing()).toEqual(['warehouse time 10.051s so far']);

      // The CREATE has ended, and dbt has worked for a second since.
      rerender(card(live({
        stage: 'runtime_work', runtime_work_milliseconds: 1_849, waiting: null,
        queries: [...LIVE_NUMBERS.queries, aQuery(2, 'CREATE', 9_800, { sent_after_milliseconds: 4_200 })],
        query_totals: [...LIVE_NUMBERS.query_totals, { kind: 'CREATE', count: 1, milliseconds: 9_800, rows: null }],
      })));
      expect(barsOf('warehouse time', 24_000).map(([, ...at]) => at)).toEqual([[11_100, 11_351], [13_200, 23_000]]);
      expect(barsOf('dbt work', 24_000).map(([, ...at]) => at)).toEqual([[12_351, 13_200], [23_000, 24_000]]);
      expect(pulsing()).toEqual(['dbt work 1.849s so far']);
    });

    it('says why it lists no query when the list may lack some of them', () => {
      const { container } = render(card(live({ queries: [] }), SECOND_OPEN));
      expect(rows()[5][0]).toBe('warehouse time · 1 query');
      expect(screen.queryByRole('table', { name: 'Queries' })).toBeNull();
      expect(container.querySelector('.query-list .info-strip')?.textContent).toMatch(/^The query list did not reach continuo/);
      expect(screen.getByRole('table', { name: 'Queries per kind' })).toBeInTheDocument();
    });

    it('reads the whole query list from the server once the attempt has ended', async () => {
      const asked = serveQueryLists(DBT_QUERIES);
      const { container, rerender } = render(card(live(), SECOND_OPEN));
      rerender(card({ attempt: 1, telemetry: EVERY_STAGE_KNOWN }, SECOND_OPEN));
      await waitFor(() => expect(asked).toEqual(['/api/attempts/t1/1/queries']));
      expect(container.querySelector('.stages-card__live')).toBeNull();
    });

    it('names the query a Python node waits for, and has no note on it', () => {
      const { container } = render(card(live(), {}, 'Python'));
      expect(container.querySelector('.stages-card__waiting')?.textContent).toBe('query 2 (CREATE) running 9.800s');
      expect(container.querySelector('.stages-card__note')).toBeNull();
    });
  });

  describe('with the medians of its node', () => {
    const withMedians = (over: Partial<TaskAttempt>, medians: NodeMedians = MEDIANS) => card(over, {}, 'dbt', medians);
    const where = (container: HTMLElement) => container.querySelector('.stages-card__where')?.textContent;

    it('shows the median beside each number, and of how many runs it is when not all have the number', () => {
      const { container } = render(withMedians({ telemetry: EVERY_STAGE_KNOWN }));
      expect(rows().map(row => row.slice(0, 3))).toEqual([
        ['continuo lease wait', '1.500s', 'median 0ms (9 runs)'],
        ['continuo wait', '120ms', 'median 110ms'],
        ['Kubernetes wait', '400ms', 'median 390ms'],
        ['Kubernetes start', '2.980s', 'median 3.050s'],
        ['dbt start', '3.100s', 'median 3.000s'],
        ['warehouse time · 312 queries', '35.600s', 'median 30.200s'],
        ['dbt work', '3.300s', 'median 3.150s'],
        ['continuo end', '1.300s', 'median 1.250s'],
      ]);
      expect(Array.from(container.querySelector('.stages-axis')!.children, head => head.textContent).slice(0, 3)).toEqual(['stage', 'time', 'median']);
      expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 1 · 48.300s');
      expect(container.querySelector('.stages-card__median')?.textContent).toBe('median 41.500s (last 10 succeeded runs)');
      expect(where(container)).toBe(
        'pod orders-t1-x7k2m · machine machine-1 · CPU time 6.412s (median 6.100s) · memory peak 393.8 MiB of 1 GiB (median 384.0 MiB, 3 runs)',
      );
    });

    it('shows no median for a number no succeeded run has', () => {
      const { container } = render(withMedians({ telemetry: NOTHING_KEPT }, {
        ...MEDIANS, whole_milliseconds: null, cpu_time_milliseconds: null, memory_peak_bytes: null,
      }));
      // The medians hold the parts of a runtime that splits up, and none of the whole of it.
      expect(rows()[4].slice(0, 3)).toEqual(['dbt (no breakdown)', '42.000s', 'median —']);
      expect(container.querySelector('.stages-card__median')?.textContent).toBe('median —');
      expect(where(container)).toBe('pod — · machine — · CPU time not measured · memory peak not measured');
    });

    it('says so when nobody measured the attempt, beside the median of those that were', () => {
      const { container } = render(withMedians({ telemetry: NOTHING_KEPT }));
      expect(where(container)).toBe(
        'pod — · machine — · CPU time not measured (median 6.100s) · memory peak not measured (median 384.0 MiB, 3 runs)',
      );
    });

    it('gives a later attempt no median for the continuo lease wait it cannot have', () => {
      render(withMedians({ attempt: 1, telemetry: IN_KUBERNETES_START }));
      expect(rows()[0]).toEqual(['continuo lease wait', '—', 'median —', 'first attempt only']);
    });

    it('names the medians of an attempt that goes on in the line of its pod, which does not move', () => {
      const attempt = withLiveNumbers(anAttempt({ attempt: 1, status: 'running', telemetry: IN_RUNTIME }), LIVE_NUMBERS);
      const { container } = render(withMedians(attempt));
      expect(rows()[5].slice(0, 3)).toEqual(['warehouse time · 1 query', '10.051s so far', 'median 30.200s']);
      expect(where(container)).toBe(
        'pod orders-t1-r1-b9q4z · machine machine-2 · median CPU time 6.100s · median memory peak 384.0 MiB (3 runs)',
      );
      // A median is never bold, as the numbers of the attempt are.
      expect(container.querySelector('.stages-card__where b')).toBeNull();
      expect(container.querySelector('.stages-card__live')?.textContent).not.toContain('median');
    });

    it('says nothing of what an attempt uses whose main container never started', () => {
      const { container } = render(withMedians({ status: 'failed', telemetry: NEVER_STARTED }));
      expect(where(container)).toBe('pod orders-t1-x7k2m · machine machine-1');
    });

    it('is the card without medians while no run of the node succeeded', () => {
      const none: NodeMedians = {
        runs: 0, stages: [], whole_milliseconds: null, cpu_time_milliseconds: null, memory_peak_bytes: null,
      };
      const { container, rerender } = render(withMedians({ telemetry: EVERY_STAGE_KNOWN }, none));
      const without = container.innerHTML;
      expect(without).not.toContain('median');
      rerender(card({ telemetry: EVERY_STAGE_KNOWN }));
      expect(container.innerHTML).toBe(without);
    });
  });

  it('says which colour is which system, and what a part is that is none of them', () => {
    const { container, rerender } = render(card({ telemetry: EVERY_STAGE_KNOWN }));
    const legend = () => Array.from(container.querySelectorAll('.systems-legend .system-name'), name => name.textContent);
    expect(legend()).toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse']);
    rerender(card({ telemetry: NO_BREAKDOWN }));
    expect(legend()).toEqual(['continuo', 'Kubernetes', 'dbt (no breakdown)', 'warehouse']);
    expect(screen.getByText('dbt (no breakdown)', { selector: '.system-name' }))
      .toHaveAttribute('title', 'dbt and warehouse time together: nobody told how it splits');
    rerender(card({ status: 'running', telemetry: IN_RUNTIME }));
    expect(screen.getByText('dbt (no breakdown yet)', { selector: '.system-name' }))
      .toHaveAttribute('title', 'dbt and warehouse time together: how it splits is not known yet');
    rerender(card({ telemetry: END_UNSEEN }));
    expect(legend()).toEqual(['continuo', 'Kubernetes', 'dbt', 'warehouse', 'unknown']);
  });

  it('says "unknown" for a stage nobody told the length of, and how long such stages took together', () => {
    const { container } = render(card({ telemetry: NOTHING_KEPT }));
    expect(rows()).toEqual([
      ['continuo lease wait', 'unknown', 'not recorded, so the whole time leaves it out'],
      ['continuo wait', 'unknown', ''],
      ['Kubernetes wait', 'unknown', ''],
      ['Kubernetes start', 'unknown', ''],
      ['dbt (no breakdown)', '42.000s', ''],
      ['continuo end', '1.300s', ''],
    ]);
    expect(container.querySelector('.stages-card__note')?.textContent)
      .toBe('The other stages marked unknown took 5.000s together.');
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 1 · 48.300s + unknown');
    expect(container.querySelector('.stages-card__where')?.textContent).toMatch(/^pod — · machine — /);
  });

  it('says that a part is missing from the whole time when nobody recorded the end of the attempt', () => {
    const { container } = render(card({ attempt: 1, telemetry: END_NOT_RECORDED }));
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 2 · 45.500s + unknown');
    expect(container.textContent).not.toContain('marked unknown');
  });

  it('says only what is missing, and nothing when no stage is unknown', () => {
    const { container, rerender } = render(card({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN }));
    const note = () => container.querySelector('.stages-card__note')?.textContent;
    expect(note()).toBeUndefined();
    expect(rows()[0]).toEqual(['continuo lease wait', 'unknown', 'not recorded, so the whole time leaves it out']);
    rerender(card({ telemetry: END_UNSEEN }));
    expect(note()).toBe('The stages marked unknown took 4m 56.500s together.');
    expect(rows().slice(4)).toEqual([['dbt (no breakdown)', 'unknown', ''], ['continuo end', 'unknown', '']]);
    rerender(card({ telemetry: EVERY_STAGE_KNOWN }));
    expect(note()).toBeUndefined();
  });

  it('draws an unknown stage hollow, over the stretch it lies in, and the stages after it from the end', () => {
    const { rerender } = render(card({ telemetry: telemetryOf([
      unknown('continuo_lease_wait'), ended('continuo_wait', 1_000), unknown('kubernetes_wait'), unknown('kubernetes_start'),
      ended('runtime', 4_000), ended('continuo_end', 1_000),
    ], 10_000) }));
    expect(barOf('continuo wait')).toEqual(['0%', '10%']);
    // Kubernetes wait and start lie somewhere in the 4 seconds after the first.
    expect(barOf('Kubernetes wait')).toEqual(['10%', '40%']);
    expect(barOf('Kubernetes start')).toEqual(['10%', '40%']);
    expect(screen.getByTitle(/^Kubernetes start/).className).toContain('stage-part--unknown');
    expect(barOf('dbt')).toEqual(['50%', '40%']);
    expect(barOf('continuo end')).toEqual(['90%', '10%']);

    // With unknown stages on both sides, nobody knows where Kubernetes start lies.
    rerender(card({ telemetry: telemetryOf([
      unknown('continuo_wait'), unknown('kubernetes_wait'), ended('kubernetes_start', 3_000), unknown('runtime'),
      unknown('continuo_end'),
    ], 10_000) }));
    expect(rows()[2]).toEqual(['Kubernetes start', '3.000s', '']);
    expect(screen.queryByTitle(/^Kubernetes start/)).toBeNull();
    expect(barOf('Kubernetes wait')).toEqual(['0%', '70%']);
    expect(barOf('dbt')).toEqual(['30%', '70%']);
  });

  it.each([
    [850, ['0', '200ms', '400ms', '600ms', '800ms']],
    [48_300, ['0', '10s', '20s', '30s', '40s']],
    [221_000, ['0', '1m', '2m', '3m']],
    [7_200_000, ['0', '30m', '1h', '1h 30m', '2h']],
  ])('puts at most six round times on the axis of %i ms', (whole, ticks) => {
    const { container } = render(card({ telemetry: { ...END_UNSEEN, whole_milliseconds: whole } }));
    expect(Array.from(container.querySelectorAll('.stages-axis__ticks .axis-tick'), t => t.textContent)).toEqual(ticks);
  });
});
