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
// the given attempts, added up.
export function SystemCells({ attempts }: { attempts: TaskAttempt[] }) {
  const split = splitTime(attempts);
  return SYSTEMS.map((system) => {
    const time = split && systemTimeText(split, system);
    return <td key={system}><span className={time ? 'nodes-ts' : 'nodes-dash'}>{time ?? '—'}</span></td>;
  });
}
