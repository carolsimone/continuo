import type { AttemptStage } from '../../server/generated/vocabulary.gen';
import type { AttemptQueries, AttemptTelemetry, ListedQuery } from '../types';
import { knownTime, startOnAxis, type PartKind, type Stretch } from './stages';

// The stages the time of a runtime splits into. Each adds up times that do not follow each
// other, as the queries of an attempt lie inside the time its runtime starts and works.
const RUNTIME_STAGES: readonly AttemptStage[] = ['runtime_start', 'warehouse_time', 'runtime_work'];

// ROUNDING_MS is how far what the queries waited together can be from the warehouse time without
// a query missing: the numbers they are worked out from were each rounded to whole milliseconds.
const ROUNDING_MS = 5;

// RuntimeOnAxis tells when the runtime of an attempt did what, in milliseconds from the start of
// the attempt, as the axis of its Stages card has them.
export interface RuntimeOnAxis {
  // When the main container started.
  start: number;
  // When the node's code started; null while it has not, and when nobody knows.
  codeStart: number | null;
  // When the attempt was in each stage of its runtime: one stretch for each time it was in it,
  // in order, and none when nobody knows when that was. A stage whose length nobody told is not
  // there.
  stretches: Partial<Record<AttemptStage, Stretch[]>>;
  // When at least one query waited, in order, also when nobody told how long they waited together.
  waits: Stretch[];
  // What the time outside waits was: the runtime's own or, when queries may be missing from the
  // list, time of the runtime and the warehouse that has no breakdown.
  outsideWaits: Extract<PartKind, 'runtime' | 'no breakdown'>;
}

// runtimeOnAxis places the runtime of an attempt and the queries of list on the attempt's axis.
// Without a list, or with one that was lost or deleted, nobody knows when a query waited: the
// warehouse time then has no place, and the runtime's start and work are drawn whole. It gives
// null when nobody told how the time of the runtime splits up, or where it starts.
export function runtimeOnAxis(telemetry: AttemptTelemetry, list: AttemptQueries | undefined): RuntimeOnAxis | null {
  const { stages, whole_milliseconds, live, main_container_started_at: started, code_started_at: codeStarted } = telemetry;
  const first = stages.findIndex(({ stage }) => stage === 'runtime_start');
  const start = first < 0 ? null : startOnAxis(telemetry, first);
  if (start === null) return null;
  const own = stages.filter(({ stage }) => RUNTIME_STAGES.includes(stage));
  const end = own.some(({ milliseconds }) => milliseconds === null) ? whole_milliseconds : start + knownTime(own);
  const lengthOf = (name: AttemptStage) => own.find(({ stage }) => stage === name)?.milliseconds ?? null;
  // An attempt that runs has no warehouse time until it sends its first query.
  const warehouseTime = own.some(({ stage }) => stage === 'warehouse_time') ? lengthOf('warehouse_time') ?? Infinity : 0;

  const listed = list?.state === 'listed' ? list : null;
  const queries = listed?.queries ?? [];
  const placesOf = (some: ListedQuery[]) => some.map(query => placeOf(query, start));
  // The query that waits now is in no list yet.
  const waiting = listed && live?.waiting;
  const waits = together([
    ...placesOf(queries), ...(waiting ? [{ start: end - waiting.milliseconds, length: waiting.milliseconds }] : []),
  ], end);
  const isWhole = listed !== null && queries.length >= listed.total_count && warehouseTime - lengthOfAll(waits) <= ROUNDING_MS;

  const hasCode = own.some(({ stage }) => stage === 'runtime_work');
  const codeStart = hasCode ? codeStartOf({
    told: started && codeStarted ? start + Date.parse(codeStarted) - Date.parse(started) : null,
    withoutQueries: start + (lengthOf('runtime_start') ?? 0),
    before: placesOf(queries.filter(q => q.before_code_start)),
    after: placesOf(queries.filter(q => !q.before_code_start)),
    isWhole,
    warehouseTime,
  }) : null;
  const startsUntil = hasCode ? codeStart : end;
  const stretches: RuntimeOnAxis['stretches'] = {
    runtime_start: startsUntil === null ? [] : freeOf(waits, start, startsUntil),
    warehouse_time: waits,
    runtime_work: codeStart === null ? [] : freeOf(waits, codeStart, end),
  };
  for (const stage of RUNTIME_STAGES) if (lengthOf(stage) === null) delete stretches[stage];
  return { start, codeStart, stretches, waits, outsideWaits: listed && !isWhole ? 'no breakdown' : 'runtime' };
}

// codeStartOf is when the node's code started, null when nobody knows. told is that moment as
// the attempt's pod told it. It and the start of the main container can come from different
// messages of the pod, each with a clock offset of its own, so the time between the two can be
// off. By one clock the pod measured how long the runtime took to start, which would have been
// over at withoutQueries, and when its queries waited, those sent before the code (before) and
// those sent after it. When every query is known (isWhole), these tell when the code started.
// When the last one before it still waited then, they add up to its answer, but for the part of a
// millisecond the times are rounded by, and told says when in that query the code started.
// When queries may be missing, the code started at told, but no sooner than withoutQueries, no
// later than after all of the warehouse time, and on the right side of every known query.
function codeStartOf({ told, withoutQueries, before, after, isWhole, warehouseTime }: {
  told: number | null;
  withoutQueries: number;
  before: Stretch[];
  after: Stretch[];
  isWhole: boolean;
  warehouseTime: number;
}): number | null {
  const within = (moment: number, from: number, to: number) => Math.min(Math.max(moment, from), to);
  const sent = (queries: Stretch[]) => queries.map(({ start }) => start);
  if (!isWhole) {
    return told === null ? null
      : within(told, Math.max(withoutQueries, ...sent(before)), Math.min(withoutQueries + warehouseTime, ...sent(after)));
  }
  const waitsBefore = together(before, Infinity);
  const at = withoutQueries + lengthOfAll(waitsBefore);
  const last = waitsBefore[waitsBefore.length - 1];
  const waitedThen = last && last.start + last.length > at - 1;
  return waitedThen && told !== null ? within(told, last.start, at) : at;
}

// placeOf is when a query waited for its answer, on the axis of an attempt whose main container
// started at start.
export function placeOf({ sent_after_milliseconds, milliseconds }: ListedQuery, start: number): Stretch {
  return { start: start + sent_after_milliseconds, length: milliseconds };
}

// gapBefore is the time before query, given by its place, in which none waited: from the last
// answer to a query sent before it. It is null for the first of waits, which has no answer
// before it, and for a query sent while another one waited.
export function gapBefore(query: Stretch, waits: Stretch[]): Stretch | null {
  const before = waits.filter(({ start }) => start < query.start).pop();
  const start = before ? before.start + before.length : query.start;
  return start < query.start ? { start, length: query.start - start } : null;
}

// together joins stretches that overlap, in order, and cuts off what lies after end.
function together(stretches: Stretch[], end: number): Stretch[] {
  const joined: Stretch[] = [];
  for (const { start, length } of [...stretches].sort((a, b) => a.start - b.start)) {
    const last = joined[joined.length - 1];
    const until = Math.min(start + length, end);
    if (last && start <= last.start + last.length) last.length = Math.max(last.length, until - last.start);
    else if (start < end) joined.push({ start, length: until - start });
  }
  return joined;
}

// freeOf is the time between from and to that lies in none of waits.
function freeOf(waits: Stretch[], from: number, to: number): Stretch[] {
  const free: Stretch[] = [];
  let at = from;
  for (const { start, length } of [...waits, { start: to, length: 0 }]) {
    const until = Math.min(start, to);
    if (until > at) free.push({ start: at, length: until - at });
    at = Math.max(at, start + length);
  }
  return free;
}

function lengthOfAll(stretches: Stretch[]): number {
  return stretches.reduce((sum, { length }) => sum + length, 0);
}
