import { Fragment } from 'react';
import { attemptLogHref } from '../attempt-log';
import { attemptClassReason, attemptPillClass, isLiveAttempt } from '../detail-page-helpers';
import LiveOutputPanel from '../live-output/LiveOutputPanel';
import LogLink from '../LogLink';
import RowToggle from '../RowToggle';
import type { DependentsCheck, NodeMedians, TaskAttempt } from '../types';
import StagesCard from './StagesCard';
import { SystemCells, SystemHeads } from './SystemColumns';
import { AttemptTime } from './TimeCell';
import { hasContinuoLeaseWait, longestOf, type RuntimeName } from './stages';
import type { OpenTask } from './useOpenAttempts';

const COLUMNS = 9;

// AttemptsTable lists every attempt of one task, in attempt order, inside the task's
// expansion block, with where the time of each went. runtime names the runtime of the
// task's node. A row opens and closes its attempt's Stages card, and a line of the card
// the attempt's queries, which open keeps. liveOutput adds the output of each attempt that
// has not ended. medians are the node's, on a page that shows them beside each number of a card.
export default function AttemptsTable({ attempts, runtime, open, liveOutput, medians }: {
  attempts: TaskAttempt[];
  runtime: RuntimeName;
  open: OpenTask;
  liveOutput: boolean;
  medians?: NodeMedians;
}) {
  const longest = longestOf(attempts.map(a => [a]));
  return (
    <table className="nodes-table run-attempts__table">
      <thead>
        <tr>
          <th>#</th>
          <th>Status</th>
          <th>Class · reason</th>
          <th className="attempt-time">Time</th>
          <SystemHeads runtime={runtime} />
          <th>Log</th>
        </tr>
      </thead>
      <tbody>
        {attempts.map(a => {
          const classReason = attemptClassReason(a);
          const live = isLiveAttempt(a);
          const expandable = Boolean(a.telemetry);
          const toggle = expandable ? () => open.toggleCard(a.attempt) : undefined;
          const isOpen = expandable && open.cards.has(a.attempt);
          return (
            <Fragment key={a.attempt}>
              <tr
                className={`attempt-row${expandable ? '' : ' nodes-row--static'}${isOpen ? ' attempt-row--open nodes-row--no-border' : ''}`}
                onClick={toggle}
              >
                <td className="nodes-attempt">
                  <RowToggle label={`Stages of attempt ${a.attempt + 1}`} isOpen={isOpen} onToggle={toggle}>
                    {a.attempt + 1}
                  </RowToggle>
                </td>
                <td><span className={`pill-sm ${attemptPillClass(a.status)}`}>{a.status}</span></td>
                <td>
                  <span className={classReason === '—' ? 'nodes-dash' : 'nodes-reason'}>{classReason}</span>
                </td>
                <td className="attempt-time"><AttemptTime attempt={a} longest={longest} runtime={runtime} /></td>
                <SystemCells attempts={[a]} />
                <td><LogLink href={attemptLogHref(a, !live)} label="open log ↗" /></td>
              </tr>
              {isOpen && (
                <tr className="nodes-row--static">
                  <td colSpan={COLUMNS}>
                    <StagesCard
                      attempt={a}
                      taskHasContinuoLeaseWait={hasContinuoLeaseWait(attempts)}
                      runtime={runtime}
                      open={open}
                      medians={medians}
                    />
                  </td>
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
