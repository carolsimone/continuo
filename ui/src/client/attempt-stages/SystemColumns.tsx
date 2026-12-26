import { Fragment } from 'react';
import type { TaskAttempt } from '../types';
import { SystemName } from './SystemsLegend';
import { splitTime, systemLabel, SYSTEMS, systemTimeText, type RuntimeName } from './stages';

// SystemHeads are the column heads of SystemCells, one per system. runtime names the
// runtime of the rows beneath.
export function SystemHeads({ runtime }: { runtime: RuntimeName }) {
  return SYSTEMS.map(system => (
    <th key={system} className="system-head"><SystemName kind={system} name={systemLabel(system, runtime)} /></th>
  ));
}

// SystemCells are the cells of a row that say what each system spent of the time of
// the given attempts, added up. A time and the marks after it, "(no breakdown)" and
// "+ unknown", are parts, each of which stays on one line.
export function SystemCells({ attempts }: { attempts: TaskAttempt[] }) {
  const split = splitTime(attempts);
  return SYSTEMS.map((system) => {
    const time = split && systemTimeText(split, system);
    return (
      <td key={system}>
        {time
          ? <span className="nodes-ts">{time.split(/ (?=[(+])/).map((part, i) => <Fragment key={part}>{i > 0 && ' '}<span className="nodes-ts__part">{part}</span></Fragment>)}</span>
          : <span className="nodes-dash">—</span>}
      </td>
    );
  });
}
