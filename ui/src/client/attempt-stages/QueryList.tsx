import { useId } from 'react';
import type { QueryListState } from '../../server/generated/vocabulary.gen';
import { formatCount } from '../node-helpers';
import type { AttemptQueries, ListedQuery, QueryTotals } from '../types';
import { queryAxis, QueryAxisHead, QueryStep } from './QuerySteps';
import { placeOf, type RuntimeOnAxis } from './runtime-on-axis';
import { formatMilliseconds, formatQueryTime, type RuntimeName } from './stages';
import type { AttemptQueriesRead } from './useAttemptQueries';
import type { QueryOrder } from './useOpenAttempts';

// NO_LIST says why an attempt has no query list, by what became of it.
const NO_LIST: Record<Exclude<QueryListState, 'listed'>, string> = {
  not_ended: 'The attempt goes on. Its queries are told when it ends.',
  no_breakdown: "Nobody told how the runtime's time splits up, so nothing is known of its queries.",
  lost: 'The query list did not reach continuo, for example because the worker restarted. Only the numbers per kind did.',
  deleted: 'The query list was deleted: it was older than this install keeps query lists. The numbers per kind stay.',
};

// QueryList shows the queries of one attempt: added up per kind and, when continuo has the
// list, one by one, in the order a person chose, each where it lies in the time between the first
// query and the last answer. goesOn tells that the attempt runs, so that more of them come.
// inRuntime places the queries in the attempt's time, null when nobody knows where its runtime
// starts.
export default function QueryList({ queries: { list, failed }, ...shown }: Shown & { queries: AttemptQueriesRead }) {
  return (
    <div className="query-list">
      {list && <Queries list={list} {...shown} />}
      {!list && !failed && <p className="query-list__note">Reading the queries…</p>}
      {!list && failed && (
        <div className="info-strip info-strip--error">
          Could not read the queries of this attempt. Close the list and open it again to retry.
        </div>
      )}
    </div>
  );
}

interface Shown {
  goesOn: boolean;
  order: QueryOrder;
  onOrder: (order: QueryOrder) => void;
  inRuntime: RuntimeOnAxis | null;
  runtime: RuntimeName;
}

function Queries({ list: { state, queries, total_count: total, totals }, goesOn, order, onOrder, inRuntime, runtime }: Shown & {
  list: AttemptQueries;
}) {
  const orderId = useId();
  return (
    <>
      <div className="query-list__head">
        <span className="section-header__title">Queries</span>
        <span className="section-header__count">{formatCount(total)}</span>
        {state === 'listed' && queries.length < total && (
          <span className="query-list__note">
            {`${formatCount(queries.length)} of ${formatCount(total)} queries shown: the slowest`}
          </span>
        )}
        {state === 'listed' && (
          <div className="form-field">
            <label htmlFor={orderId}>Order</label>
            <select id={orderId} value={order} onChange={e => onOrder(e.target.value === 'sent' ? 'sent' : 'slowest')}>
              <option value="slowest">Slowest first</option>
              <option value="sent">As sent</option>
            </select>
          </div>
        )}
      </div>
      <div className="query-list__tables">
        <TotalsTable totals={totals} />
        {state === 'listed'
          ? <ListTable queries={order === 'slowest' ? bySlowest(queries) : queries} inRuntime={inRuntime} runtime={runtime} />
          : <div className="info-strip info-strip--neutral">{NO_LIST[state]}</div>}
      </div>
      {state === 'listed' && (
        <p className="query-list__note">
          {goesOn && 'A query is listed once it has ended. '}
          continuo never keeps the SQL of a query.
        </p>
      )}
    </>
  );
}

// TotalsTable adds the queries up per kind, the kind that took longest first.
function TotalsTable({ totals }: { totals: QueryTotals[] }) {
  return (
    <div className="query-list__box">
      <table className="nodes-table query-table" aria-label="Queries per kind">
        <thead>
          <tr>
            <th>Kind</th>
            <th className="query-table__number">Queries</th>
            <th className="query-table__number">Took</th>
            <th className="query-table__number">Rows</th>
          </tr>
        </thead>
        <tbody>
          {bySlowest(totals).map(({ kind, count, milliseconds, rows }) => (
            <tr key={kind} className="nodes-row--static">
              <td>{kind}</td>
              <td className="query-table__number">{formatCount(count)}</td>
              <td className="query-table__number">{formatQueryTime(milliseconds)}</td>
              <Rows rows={rows} />
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// ListTable lists queries one by one, in a box that scrolls by itself. The columns for the
// table a query is about and for the notes are there only when a query fills them, and the one
// that draws the queries only when their place is known (inRuntime).
function ListTable({ queries, inRuntime, runtime }: { queries: ListedQuery[] } & Pick<Shown, 'inRuntime' | 'runtime'>) {
  const namesTables = queries.some(q => q.table !== null);
  const hasNotes = queries.some(q => q.failed);
  const steps = inRuntime && queries.length > 0 && { inRuntime, axis: queryAxis(queries, inRuntime) };
  return (
    <div className={`query-list__box query-list__box--list${steps ? ' query-list__box--steps' : ''}`}>
      <table className="nodes-table query-table" aria-label="Queries">
        <thead>
          <tr>
            <th className="query-table__number">#</th>
            <th>Kind</th>
            {namesTables && <th>Table</th>}
            <th className="query-table__number">Sent at</th>
            <th className="query-table__number">Took</th>
            {steps && <QueryAxisHead {...steps} />}
            <th className="query-table__number">Rows</th>
            {hasNotes && <th>Note</th>}
          </tr>
        </thead>
        <tbody>
          {queries.map(q => (
            <tr key={q.position} className="nodes-row--static">
              <td className="query-table__number">{q.position}</td>
              <td>{q.kind}</td>
              {namesTables && <td>{q.table === null ? <Dash /> : <code>{q.table}</code>}</td>}
              <td className="query-table__number">
                {inRuntime ? formatMilliseconds(Math.round(placeOf(q, inRuntime.start).start)) : <Dash />}
              </td>
              <td className="query-table__number">{formatQueryTime(q.milliseconds)}</td>
              {steps && <QueryStep query={q} runtime={runtime} {...steps} />}
              <Rows rows={q.rows} />
              {hasNotes && <td>{q.failed ? <span className="pill-sm pill-sm--failed">failed</span> : <Dash />}</td>}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Rows({ rows }: { rows: number | null }) {
  return (
    <td className="query-table__number">
      {rows === null ? <Dash /> : formatCount(rows)}
    </td>
  );
}

function Dash() {
  return <span className="nodes-dash">—</span>;
}

// bySlowest puts what took longest first, and keeps the order of what took equally long.
function bySlowest<T extends { milliseconds: number }>(timed: T[]): T[] {
  return [...timed].sort((a, b) => b.milliseconds - a.milliseconds);
}
