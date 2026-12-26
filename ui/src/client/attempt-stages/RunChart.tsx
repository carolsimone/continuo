import { useState } from 'react';
import { formatDate, isLiveAttempt, isTerminalStatus, latestAttempt } from '../detail-page-helpers';
import { kindLabel } from '../node-helpers';
import type { RunStatus } from '../../server/generated/vocabulary.gen';
import type { NodeMedians, NodeRun } from '../types';
import { StageParts } from './StageBar';
import SystemsLegend from './SystemsLegend';
import {
  axisTicks, currentStageOf, formatMilliseconds, longestOf, percent, runtimeName, splitTime, systemParts, wholeTimeText,
} from './stages';

// How wide the place of a run gets where there is room, and for how many runs there always is.
const PLACE_WIDTH_PX = 56;
const FEWEST_PLACES = 5;

// RunChart draws how long the last runs of a node took: one bar per run, the oldest first,
// each with the time of all its attempts split by system, all on one scale, under it a dot
// with the status of the node's task, and across them the median of the last succeeded runs.
// Above the bars stand the numbers of the run the pointer is on, or else of the newest one
// that started. The bars take no focus, as the table of the history holds every number of
// theirs. runs is the history, the newest run first. There is no chart while no run has ever
// started.
export default function RunChart({ runs, medians }: { runs: NodeRun[]; medians: NodeMedians | undefined }) {
  const [pointed, setPointed] = useState<string | null>(null);
  const newestFirst = runs.map(chartedRun);
  const newestStarted = newestFirst.find(r => r.split);
  if (!newestStarted) return null;
  const oldestFirst = [...newestFirst].reverse();
  const median = medians?.whole_milliseconds?.value;
  const top = Math.max(longestOf(runs.map(r => r.attempts ?? [])), median ?? 0);
  const shown = oldestFirst.find(r => r.id === pointed) ?? newestStarted;
  const dates = datesUnder(runs.map(r => r.created_at).reverse());
  return (
    <div className={`run-chart${median === undefined ? '' : ' run-chart--median'}`}>
      <div className="run-chart__shown">
        <span className="run-chart__run"><b>{shown.created}</b>{` · ${[shown.kind, shown.status, ...shown.took].join(' · ')}`}</span>
        {shown.split && <SystemsLegend split={shown.split} runtime={shown.runtime} times />}
      </div>
      <div className="run-chart__plot" style={{ maxWidth: PLACE_WIDTH_PX * Math.max(FEWEST_PLACES, runs.length) }}>
        <div aria-hidden="true">
          {axisTicks(top).ticks.map(({ at, label }) => (
            <div key={at} className="run-chart__line" style={{ bottom: percent(at, top) }}>
              <span className="run-chart__tick">{label}</span>
            </div>
          ))}
        </div>
        <ol
          className="run-chart__runs"
          aria-label="Time per run, the oldest first"
          // A finger leaves a bar as soon as it is lifted, so what it pointed at stays.
          onPointerLeave={e => e.pointerType !== 'touch' && setPointed(null)}
        >
          {oldestFirst.map(({ id, created, status, took, split, parts }, i) => (
            <li
              key={id}
              className={`run-chart__place${id === shown.id ? ' run-chart__place--shown' : ''}`}
              onPointerEnter={() => setPointed(id)}
            >
              {split
                ? (
                  <div
                    className="run-chart__bar"
                    role="img"
                    aria-label={[`${created}: ${[status, ...took].join(', ')}`, ...parts.map(p => p.text)].join('; ')}
                    style={{ height: percent(split.whole, top) }}
                  >
                    <StageParts parts={parts} />
                  </div>
                )
                : <span className="sr-only">{`${created}: ${[status, ...took].join(', ')}`}</span>}
              <span className={`rp-dot rp-${status}`} aria-hidden="true" />
              {dates[i] && <span className="run-chart__when" aria-hidden="true">{dates[i]}</span>}
            </li>
          ))}
        </ol>
        {median !== undefined && (
          <div className="run-chart__median" style={{ bottom: percent(median, top) }}>
            <span>{`median ${formatMilliseconds(median)}`}</span>
          </div>
        )}
      </div>
    </div>
  );
}

// chartedRun is what the chart says of one run: how long it took in words (took), and the
// split of that time, null when no attempt of it was ever dispatched. A node's task that
// succeeded with no attempt is one a rerun or a rebase inherited from an earlier run.
function chartedRun({ task_id, created_at, kind, task_status: status, node_type, attempts = [] }: NodeRun) {
  const runtime = runtimeName(node_type);
  const newest = latestAttempt(attempts);
  const split = splitTime(attempts);
  const run = { id: task_id, created: formatDate(created_at), kind: kindLabel(kind), status, runtime, split };
  if (!split || !newest) {
    const why = status === 'succeeded' ? 'inherited from an earlier run'
      : isTerminalStatus(status as RunStatus) ? 'never started' : 'not started yet';
    return { ...run, took: [why], parts: [] };
  }
  return {
    ...run,
    took: [wholeTimeText(split, isLiveAttempt(newest)), ...(attempts.length > 1 ? [`${attempts.length} attempts`] : [])],
    parts: systemParts(split, currentStageOf(newest), runtime),
  };
}

// datesUnder gives the words under the bars, given when their runs were created, the oldest
// first: at most six, each with the day of its run or, when the one before it has the same
// day, the time. The other bars have none.
function datesUnder(created: (string | null)[]): (string | null)[] {
  const step = Math.ceil(created.length / 6);
  let before: string | null = null;
  return created.map((iso, i) => {
    const at = new Date(iso ?? NaN);
    if (i % step !== 0 || Number.isNaN(at.getTime())) return null;
    const day = at.toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
    if (day === before) return at.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
    before = day;
    return day;
  });
}
