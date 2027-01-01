import type { ListedQuery } from '../types';
import { gapBefore, placeOf, type RuntimeOnAxis } from './runtime-on-axis';
import {
  axisTicks, formatQueryTime, partClass, percent, runtimeAndWarehouse, systemLabel, tickEdge, type PartKind, type RuntimeName, type Stretch,
} from './stages';

// queryAxis is the time the queries of a list are drawn on: from the first one sent to the last
// answer, on the axis of their attempt.
export function queryAxis(queries: ListedQuery[], { start }: RuntimeOnAxis): Stretch {
  const places = queries.map(query => placeOf(query, start));
  const from = Math.min(...places.map(place => place.start));
  return { start: from, length: Math.max(...places.map(place => place.start + place.length)) - from };
}

// codeStartOn is where the node's code started on axis, null when that is not known or lies
// outside of it.
function codeStartOn({ start, length }: Stretch, { codeStart }: RuntimeOnAxis): string | null {
  return codeStart !== null && codeStart >= start && codeStart <= start + length ? percent(codeStart - start, length) : null;
}

// QueryAxisHead is the head of the column that draws the queries of a list: round times over
// their places, and where the node's code started.
export function QueryAxisHead({ axis, inRuntime }: { axis: Stretch; inRuntime: RuntimeOnAxis }) {
  const codeStart = codeStartOn(axis, inRuntime);
  const tick = (at: number) => ({ edge: tickEdge(at - axis.start, axis.length), style: { left: percent(at - axis.start, axis.length) } });
  return (
    <th className="query-steps" aria-label="When">
      <div className="query-steps__axis" aria-hidden="true">
        {axisTicks(axis.start + axis.length, axis.start).ticks.map(({ at, label }) => (
          <span key={at} className={`axis-tick${tick(at).edge}`} style={tick(at).style}>{label}</span>
        ))}
        {codeStart !== null && (
          <span className={`query-steps__model-name axis-tick${tick(inRuntime.codeStart!).edge}`} style={{ left: codeStart }}>model starts</span>
        )}
      </div>
    </th>
  );
}

// QueryStep draws one query of a list on the axis of the list: the time before it in which no query waited, and then the
// query, so that the rows of a list in the order its queries were sent make a staircase.
export function QueryStep({ query, axis, inRuntime, runtime }: {
  query: ListedQuery;
  axis: Stretch;
  inRuntime: RuntimeOnAxis;
  runtime: RuntimeName;
}) {
  const codeStart = codeStartOn(axis, inRuntime);
  const place = placeOf(query, inRuntime.start);
  const gap = gapBefore(place, inRuntime.stretches.warehouse_time ?? []);
  const gapName = inRuntime.between === 'runtime' ? systemLabel('runtime', runtime) : runtimeAndWarehouse(runtime);
  const parts: { kind: PartKind; at: Stretch; text: string }[] = [
    { kind: 'warehouse', at: place, text: `${query.kind} ${formatQueryTime(query.milliseconds)}` },
  ];
  if (gap) parts.unshift({ kind: inRuntime.between, at: gap, text: `${gapName} ${formatQueryTime(gap.length)}` });
  return (
    <td className="query-steps">
      <div className="query-steps__track">
        {codeStart !== null && <span className="query-steps__model" style={{ left: codeStart }} />}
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
