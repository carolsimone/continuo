import { useState } from 'react';
import { formatDate } from '../detail-page-helpers';
import { kindLabel } from '../node-helpers';
import { StageParts } from './StageBar';
import SystemsLegend from './SystemsLegend';
import { axisTicks, formatMilliseconds, percent, type BarPart, type RuntimeName, type TimeSplit } from './stages';

// For how many runs there always is a place.
const FEWEST_PLACES = 5;

// ChartRun is what a chart of runs draws and says of one run.
export interface ChartRun {
  id: string;
  createdAt: string | null;
  kind: string;
  // The status of the dot under the bar.
  status: string;
  // What stands after the status, such as how long the run took in words.
  took: string[];
  // The time the bar shows, null when there is none, and its parts from the baseline up.
  split: TimeSplit | null;
  parts: BarPart[];
  runtime: RuntimeName;
  // How long the run itself took, in milliseconds, which is a line across its bar.
  length?: number | null;
}

// RunBars draws the last runs of something: one bar per run, the oldest first, split by
// system, all on one scale, with a dot for its status under it and, when a run has a length,
// a line at it. A median is a line across the bars. Above the bars stand the numbers of the
// run the pointer or the keyboard is on, or else of the newest one that has a bar. runs has
// the newest run first, and at least one. label names the chart for a screen reader. A
// focusable chart lets the keyboard reach each run, for a page that has the numbers nowhere
// else. A tall one is the main thing on its page.
export default function RunBars({ runs, label, median, focusable = false, tall = false }: {
  runs: ChartRun[];
  label: string;
  median?: number;
  focusable?: boolean;
  tall?: boolean;
}) {
  const [pointed, setPointed] = useState<string | null>(null);
  const [focused, setFocused] = useState<string | null>(null);
  const oldestFirst = [...runs].reverse();
  const top = Math.max(median ?? 0, ...runs.map(r => Math.max(r.split?.whole ?? 0, r.length ?? 0)));
  const byId = (id: string | null) => runs.find(r => r.id === id);
  const shown = byId(pointed) ?? byId(focused) ?? runs.find(r => r.split) ?? runs[0];
  const dates = datesUnder(oldestFirst.map(r => r.createdAt));
  const className = ['run-chart', median !== undefined && 'run-chart--median', tall && 'run-chart--tall'].filter(Boolean).join(' ');
  return (
    <div className={className}>
      <div className="run-chart__shown">
        <span className="run-chart__run">
          <b>{formatDate(shown.createdAt)}</b>{` · ${[kindLabel(shown.kind), shown.status, ...shown.took].join(' · ')}`}
          {shown.length != null && (
            <>{' · '}<span className="run-chart__length-key" aria-hidden="true" />{lengthText(shown.length)}</>
          )}
        </span>
        {shown.split && <SystemsLegend split={shown.split} runtime={shown.runtime} times />}
      </div>
      <div className="run-chart__plot" style={{ maxWidth: `calc(${Math.max(FEWEST_PLACES, runs.length)} * var(--run-place-width))` }}>
        <div aria-hidden="true">
          {axisTicks(top).ticks.map(({ at, label: time }) => (
            <div key={at} className="run-chart__line" style={{ bottom: percent(at, top) }}>
              <span className="run-chart__tick">{time}</span>
            </div>
          ))}
        </div>
        <ol
          className="run-chart__runs"
          aria-label={label}
          // A finger leaves a bar as soon as it is lifted, so what it pointed at stays.
          onPointerLeave={e => e.pointerType !== 'touch' && setPointed(null)}
        >
          {oldestFirst.map(({ id, createdAt, status, took, split, parts, length }, i) => {
            const inWords = `${formatDate(createdAt)}: ${[status, ...took, ...(length != null ? [lengthText(length)] : [])].join(', ')}`;
            return (
              <li
                key={id}
                className={`run-chart__place${id === shown.id ? ' run-chart__place--shown' : ''}`}
                tabIndex={focusable ? 0 : undefined}
                onPointerEnter={() => setPointed(id)}
                onFocus={() => setFocused(id)}
                onBlur={() => setFocused(null)}
              >
                {split
                  ? (
                    <div
                      className="run-chart__bar"
                      role="img"
                      aria-label={[inWords, ...parts.map(p => p.text)].join('; ')}
                      style={{ height: percent(split.whole, top) }}
                    >
                      <StageParts parts={parts} />
                    </div>
                  )
                  : <span className="sr-only">{inWords}</span>}
                {length != null && <span className="run-chart__length" style={{ bottom: percent(length, top) }} aria-hidden="true" />}
                <span className={`rp-dot rp-${status}`} aria-hidden="true" />
                {dates[i] && (
                  <span className={`run-chart__when${dates[i].spare ? ' run-chart__when--spare' : ''}`} aria-hidden="true">{dates[i].text}</span>
                )}
              </li>
            );
          })}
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

function lengthText(milliseconds: number): string {
  return `run length ${formatMilliseconds(milliseconds)}`;
}

// datesUnder gives the words under the bars, given when their runs were created, the oldest
// first: at most six, each with the day of its run or, when that day already stands before it,
// the time. The other bars have none. Every second one is spare: a chart too narrow for six
// does without it, so a time follows only a day that such a chart shows too.
function datesUnder(created: (string | null)[]): ({ text: string; spare: boolean } | null)[] {
  const step = Math.ceil(created.length / 6);
  let dayBefore: string | null = null;
  return created.map((iso, i) => {
    const at = new Date(iso ?? NaN);
    if (i % step !== 0 || Number.isNaN(at.getTime())) return null;
    const spare = (i / step) % 2 === 1;
    const day = at.toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
    if (day === dayBefore) return { text: at.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' }), spare };
    if (!spare) dayBefore = day;
    return { text: day, spare };
  });
}
