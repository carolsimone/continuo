import { Fragment, useState } from 'react';
import { attemptLogHref } from '../attempt-log';
import { attemptClassReason, attemptPillClass, isLiveAttempt } from '../detail-page-helpers';
import { expandableRow, toggled } from '../expandable-row';
import LiveOutputPanel from '../live-output/LiveOutputPanel';
import LogLink from '../LogLink';
import type { DependentsCheck, TaskAttempt } from '../types';
import StagesCard from './StagesCard';
import { SystemCells, SystemHeads } from './SystemColumns';
import { AttemptTime } from './TimeCell';
import { longestOf } from './stages';

const COLUMNS = 8;

// AttemptsTable lists every attempt of one task, in attempt order, inside the task's
// expansion block, with where the time of each went. A row opens and closes its
// attempt's Stages card. The newest attempt's card is open when the table appears, and
// from then on only a person opens or closes one: a poll that brings another attempt
// leaves the cards as they are. liveOutput adds the output of each attempt that has not
// ended.
export default function AttemptsTable({ attempts, liveOutput }: { attempts: TaskAttempt[]; liveOutput: boolean }) {
  const [open, setOpen] = useState<ReadonlySet<number>>(() => new Set([attempts[attempts.length - 1].attempt]));
  const longest = longestOf(attempts.map(a => [a]));
  return (
    <table className="nodes-table run-attempts__table">
      <thead>
        <tr>
          <th>#</th>
          <th>Status</th>
          <th>Class · reason</th>
          <th className="attempt-time">Time</th>
          <SystemHeads />
          <th>Log</th>
        </tr>
      </thead>
      <tbody>
        {attempts.map(a => {
          const classReason = attemptClassReason(a);
          const live = isLiveAttempt(a);
          const expandable = Boolean(a.telemetry);
          const isOpen = expandable && open.has(a.attempt);
          return (
            <Fragment key={a.attempt}>
              <tr
                className={`attempt-row${expandable ? '' : ' nodes-row--static'}${isOpen ? ' attempt-row--open nodes-row--no-border' : ''}`}
                {...(expandable ? expandableRow(isOpen, () => setOpen(prev => toggled(prev, a.attempt))) : {})}
              >
                <td className="nodes-attempt">
                  <span className={`remediation-chevron${isOpen ? ' remediation-chevron--open' : ''}`} aria-hidden="true">
                    {expandable && '▸'}
                  </span>
                  {a.attempt + 1}
                </td>
                <td><span className={`pill-sm ${attemptPillClass(a.status)}`}>{a.status}</span></td>
                <td>
                  <span className={classReason === '—' ? 'nodes-dash' : 'nodes-reason'}>{classReason}</span>
                </td>
                <td className="attempt-time"><AttemptTime attempt={a} longest={longest} /></td>
                <SystemCells attempts={[a]} />
                <td><LogLink href={attemptLogHref(a, !live)} label="open log ↗" /></td>
              </tr>
              {isOpen && (
                <tr className="nodes-row--static">
                  <td colSpan={COLUMNS}><StagesCard attempt={a} /></td>
                </tr>
              )}
              <DependentsCheckFindings dependentsCheck={a.dependents_check} />
              {liveOutput && live && (
                <tr className="nodes-row--static">
                  <td colSpan={COLUMNS}>
                    <LiveOutputPanel key={`${a.task_id}/${a.attempt}`} taskId={a.task_id} attempt={a.attempt} />
                  </td>
                </tr>
              )}
            </Fragment>
          );
        })}
      </tbody>
    </table>
  );
}

// DependentsCheckFindings is the sub-row under a seed attempt that lists what its
// dependents check found wrong: each dependant outside the set the load may drop and
// each acknowledged object the drop after the load could not remove. It renders
// nothing when there is neither.
function DependentsCheckFindings({ dependentsCheck }: { dependentsCheck: DependentsCheck | null | undefined }) {
  const outside = (dependentsCheck?.dependents ?? []).filter(d => !d.allowed);
  const failed = (dependentsCheck?.drops ?? []).filter(d => d.outcome === 'failed');
  if (outside.length === 0 && failed.length === 0) return null;
  return (
    <tr className="remediation-subrow nodes-row--static">
      <td colSpan={COLUMNS}>
        <div className="remediation-subrow__lines">
          {outside.length > 0 && (
            <>
              <span className="remediation-subrow__label">outside objects</span>
              {outside.map(d => (
                <div className="remediation-subrow__line" key={`${d.schema}.${d.name}`}>
                  {`${d.schema}.${d.name} (${d.kind}${d.owner ? `, owner ${d.owner}` : ''})`}
                </div>
              ))}
            </>
          )}
          {failed.length > 0 && (
            <>
              <span className="remediation-subrow__label">not dropped</span>
              {failed.map(d => (
                <div className="remediation-subrow__line" key={`${d.schema}.${d.name}`}>
                  {`${d.schema}.${d.name}: ${d.error}`}
                </div>
              ))}
            </>
          )}
        </div>
      </td>
    </tr>
  );
}
