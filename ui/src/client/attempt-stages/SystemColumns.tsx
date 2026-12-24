import type { TaskAttempt } from '../types';
import { SystemName } from './SystemsLegend';
import { splitTime, SYSTEMS, systemTimeText } from './stages';

// SystemHeads are the column heads of SystemCells, one per system.
export function SystemHeads() {
  return SYSTEMS.map(system => <th key={system} className="system-head"><SystemName system={system} /></th>);
}

// SystemCells are the cells of a row that say what each system spent of the time of
// the given attempts, added up.
export function SystemCells({ attempts }: { attempts: TaskAttempt[] }) {
  const split = splitTime(attempts);
  return SYSTEMS.map((system) => {
    const text = split ? systemTimeText(split.systems[system]) : '—';
    return <td key={system}><span className={text === '—' ? 'nodes-dash' : 'nodes-ts'}>{text}</span></td>;
  });
}
