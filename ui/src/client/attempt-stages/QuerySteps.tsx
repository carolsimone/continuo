import type { ListedQuery } from '../types';
import { gapBefore, placeOf, type RuntimeOnAxis } from './runtime-on-axis';
import {
  axisTicks, formatQueryTime, partClass, percent, runtimeAndWarehouse, tickEdge, type PartKind, type RuntimeName, type Stretch,
} from './stages';

// queryAxis is the time the queries of a list are drawn on: from the first one sent to the last
// answer, on the axis of their attempt.
export function queryAxis(queries: ListedQuery[], { start }: RuntimeOnAxis): Stretch {
  const places = queries.map(query => placeOf(query, start));
  const from = Math.min(...places.map(place => place.start));
  return { start: from, length: Math.max(...places.map(place => place.start + place.length)) - from };
}

// codeStartOn is how long after the start of axis the node's code started, null when nobody knows
// or it did outside of axis.
function codeStartOn({ start, length }: Stretch, { codeStart }: RuntimeOnAxis): number | null {
  return codeStart !== null && codeStart >= start && codeStart <= start + length ? codeStart - start : null;
}

// QueryAxisHead is the head of the column that draws the queries of a list: round times over
// their places, and where the node's code started.
export function QueryAxisHead({ axis, inRuntime }: { axis: Stretch; inRuntime: RuntimeOnAxis }) {
  const { start, length } = axis;
  const labels = axisTicks(start + length, start).ticks.map(({ at, label }) => ({ after: at - start, label, ownClass: '' }));
  const codeStart = codeStartOn(axis, inRuntime);
  if (codeStart !== null) labels.push({ after: codeStart, label: 'model starts', ownClass: ' query-steps__model-name' });
  return (
    <th className="query-steps" aria-label="When">
      <div className="query-steps__axis" aria-hidden="true">
        {labels.map(({ after, label, ownClass }) => (
          <span key={label} className={`axis-tick${tickEdge(after, length)}${ownClass}`} style={{ left: percent(after, length) }}>{label}</span>
        ))}
      </div>
    </th>
  );
}

// QueryStep draws one query of a list on the axis of the list: the time before it in which no
// query waited, and then the query, so that the rows of a list in the order its queries were sent
// make a staircase.
export function QueryStep({ query, axis, inRuntime, runtime }: {
  query: ListedQuery;
  axis: Stretch;
  inRuntime: RuntimeOnAxis;
  runtime: RuntimeName;
}) {
  const { start, waits, outsideWaits } = inRuntime;
  const codeStart = codeStartOn(axis, inRuntime);
  const place = placeOf(query, start);
  const gap = gapBefore(place, waits);
  const gapName = outsideWaits === 'runtime' ? runtime : runtimeAndWarehouse(runtime);
  const parts: { kind: PartKind; at: Stretch; text: string }[] = [
    { kind: 'warehouse', at: place, text: `${query.kind} ${formatQueryTime(query.milliseconds)}` },
  ];
  if (gap) parts.unshift({ kind: outsideWaits, at: gap, text: `${gapName} ${formatQueryTime(gap.length)}` });
  return (
    <td className="query-steps">
      <div className="query-steps__track">
        {codeStart !== null && <span className="query-steps__model" style={{ left: percent(codeStart, axis.length) }} />}
        <div role="img" aria-label={parts.map(({ text }) => text).join('; ')}>
          {parts.map(({ kind, at, text }) => (
            <span
              key={kind}
              className={`query-steps__part ${partClass(kind)}`}
              style={{ left: percent(at.start - axis.start, axis.length), width: percent(at.length, axis.length) }}
              title={text}
            />
          ))}
        </div>
      </div>
    </td>
  );
}
