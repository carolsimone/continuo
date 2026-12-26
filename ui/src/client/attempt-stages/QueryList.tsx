import { useEffect, useId, useState } from 'react';
import type { QueryListState } from '../../server/generated/vocabulary.gen';
import { formatCount } from '../node-helpers';
import { readJson } from '../read-json';
import type { AttemptQueries, ListedQuery, QueryTotals } from '../types';
import { formatMilliseconds } from './stages';
import type { OpenQueryList } from './useOpenAttempts';

// NO_LIST says why an attempt has no query list, by what became of it.
const NO_LIST: Record<Exclude<QueryListState, 'listed'>, string> = {
  not_ended: 'The attempt goes on. Its queries are told when it ends.',
  no_breakdown: "Nobody told how the runtime's time splits up, so nothing is known of its queries.",
  lost: 'The query list did not reach continuo, for example because the worker restarted. Only the numbers per kind did.',
  deleted: 'The query list was deleted: it was older than this install keeps query lists. The numbers per kind stay.',
};

// QueryList shows the queries of one attempt: added up per kind and, when continuo has the
// list, one by one. soFar are the queries of an attempt that runs which ended so far, as its
// pod tells them. Without soFar it reads them, and gives the answer to onChange, and the
// order a person chooses too, whose caller keeps both in list: a list that was hidden for a
// while comes back as it was, without another read. A read that failed, or that hiding the
// list stopped, is made again.
export default function QueryList({ taskId, attempt, list: { order, answer: read }, soFar, onChange }: {
  taskId: string;
  attempt: number;
  list: OpenQueryList;
  soFar?: AttemptQueries;
  onChange: (changed: Partial<OpenQueryList>) => void;
}) {
  const [failed, setFailed] = useState(false);
  const answer = soFar ?? read;
  const isKnown = answer !== undefined;
  useEffect(() => {
    if (isKnown) return undefined;
    const request = new AbortController();
    const settle = (show: () => void) => { if (!request.signal.aborted) show(); };
    readJson<AttemptQueries>(`/api/attempts/${encodeURIComponent(taskId)}/${attempt}/queries`, request.signal)
      .then(got => settle(() => onChange({ answer: got })), () => settle(() => setFailed(true)));
    return () => request.abort();
  }, [taskId, attempt, isKnown]);

  return (
    <div className="query-list">
      {answer && (
        <Queries answer={answer} goesOn={soFar !== undefined} order={order} onOrder={chosen => onChange({ order: chosen })} />
      )}
      {!answer && !failed && <p className="query-list__note">Reading the queries…</p>}
      {!answer && failed && (
        <div className="info-strip info-strip--error">
          Could not read the queries of this attempt. Close the list and open it again to retry.
        </div>
      )}
    </div>
  );
}

function Queries({ answer: { state, queries, total_count: total, totals }, goesOn, order, onOrder }: {
  answer: AttemptQueries;
  goesOn: boolean;
  order: OpenQueryList['order'];
  onOrder: (order: OpenQueryList['order']) => void;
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
          ? <ListTable queries={order === 'slowest' ? bySlowest(queries) : queries} />
          : <div className="info-strip info-strip--neutral">{NO_LIST[state]}</div>}
      </div>
      {state === 'listed' && (
        <p className="query-list__note">
          {goesOn && 'A query is listed once it has ended. '}
          At counts from the start of the main container. continuo never keeps the SQL of a query.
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
            <th className="query-table__number">Time</th>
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
// table a query is about and for the notes are there only when a query fills them.
function ListTable({ queries }: { queries: ListedQuery[] }) {
  const namesTables = queries.some(q => q.table !== null);
  const hasNotes = queries.some(q => q.failed || q.before_code_start);
  return (
    <div className="query-list__box query-list__box--list">
      <table className="nodes-table query-table" aria-label="Queries">
        <thead>
          <tr>
            <th className="query-table__number">#</th>
            <th>Kind</th>
            {namesTables && <th>Table</th>}
            <th className="query-table__number">At</th>
            <th className="query-table__number">Time</th>
            <th className="query-table__number">Rows</th>
            {hasNotes && <th>Note</th>}
          </tr>
        </thead>
        <tbody>
          {queries.map(q => (
            <tr key={q.position} className="nodes-row--static">
              <td className="query-table__number">{q.position}</td>
              <td>{q.kind}</td>
              {namesTables && <td>{q.table === null ? <span className="nodes-dash">—</span> : <code>{q.table}</code>}</td>}
              <td className="query-table__number">+{formatQueryTime(q.sent_after_milliseconds)}</td>
              <td className="query-table__number">{formatQueryTime(q.milliseconds)}</td>
              <Rows rows={q.rows} />
              {hasNotes && (
                <td>
                  {q.failed && <span className="pill-sm pill-sm--failed">failed</span>}
                  {q.before_code_start && <span className="pill-sm pill-sm--muted">before the model started</span>}
                  {!q.failed && !q.before_code_start && <span className="nodes-dash">—</span>}
                </td>
              )}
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
      {rows === null ? <span className="nodes-dash">—</span> : formatCount(rows)}
    </td>
  );
}

// bySlowest puts what took longest first, and keeps the order of what took equally long.
function bySlowest<T extends { milliseconds: number }>(timed: T[]): T[] {
  return [...timed].sort((a, b) => b.milliseconds - a.milliseconds);
}

// formatQueryTime writes a time that can be a part of a millisecond: "<1ms", never "0ms",
// for one that is.
export function formatQueryTime(ms: number): string {
  return ms > 0 && ms < 1 ? '<1ms' : formatMilliseconds(Math.round(ms));
}
