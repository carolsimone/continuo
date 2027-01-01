import { NODE_TYPE_RUNTIME } from '../../server/generated/vocabulary.gen';
import { isLiveAttempt } from '../detail-page-helpers';
import type { AttemptTelemetry, StageTime, TaskAttempt } from '../types';

// The systems an attempt's time is split by: continuo, Kubernetes, the node's
// runtime and the warehouse.
export type System = 'continuo' | 'Kubernetes' | 'runtime' | 'warehouse';
export const SYSTEMS: readonly System[] = ['continuo', 'Kubernetes', 'runtime', 'warehouse'];

// RuntimeName is what people call a node's runtime. "runtime" is one that is not
// known, and the runtimes of several nodes together.
export type RuntimeName = 'dbt' | 'Python' | 'runtime';

const RUNTIME_NAMES: Readonly<Record<string, RuntimeName>> = { dbt: 'dbt', python: 'Python' };

// runtimeName names the runtime that runs the nodes of a type.
export function runtimeName(nodeType: string | undefined): RuntimeName {
  const runtime = (NODE_TYPE_RUNTIME as Readonly<Record<string, string>>)[nodeType ?? ''];
  return RUNTIME_NAMES[runtime] ?? 'runtime';
}

// sharedRuntimeName names the runtime of rows that stand under one head: the one that
// all of them with a known runtime have.
export function sharedRuntimeName(names: RuntimeName[]): RuntimeName {
  const [first, ...others] = new Set(names.filter(name => name !== 'runtime'));
  return first && others.length === 0 ? first : 'runtime';
}

// systemLabel is a system's name as people read it, with the runtime's own name.
export function systemLabel(system: System, runtime: RuntimeName): string {
  return system === 'runtime' ? runtime : system;
}

// stageLabel is a stage's name as people read it, such as "Kubernetes start" and, for a
// dbt node, "dbt work".
export function stageLabel(stage: string, runtime: RuntimeName = 'runtime'): string {
  return stage.replace(/_/g, ' ').replace('kubernetes', 'Kubernetes').replace(/^runtime/, runtime);
}

// hasNoBreakdown tells the stage that is the whole runtime with its queries, which an
// attempt has when nobody told how that time splits up.
function hasNoBreakdown(stage: string): boolean {
  return stage === 'runtime';
}

// systemOf is the system that spends a stage's time, which the stage is named
// after. A stage of none of the other three runs in the node's main container, so it
// is the runtime's, also when a newer server named it.
export function systemOf(stage: string): System {
  if (stage.startsWith('continuo_')) return 'continuo';
  if (stage.startsWith('kubernetes_')) return 'Kubernetes';
  if (stage.startsWith('warehouse_')) return 'warehouse';
  return 'runtime';
}

// gotToRuntime tells whether an attempt has got to its runtime, by the stages it has got to.
export function gotToRuntime(stages: { stage: string }[]): boolean {
  return stages.some(({ stage }) => ['runtime', 'warehouse'].includes(systemOf(stage)));
}

// formatMilliseconds writes a duration to the millisecond: 850ms, 41.027s,
// 1m 22.310s, 1h 2m 3.004s.
export function formatMilliseconds(ms: number): string {
  if (ms < 1_000) return `${ms}ms`;
  return afterMinutes(Math.floor(ms / 60_000), `${((ms % 60_000) / 1_000).toFixed(3)}s`);
}

// formatQueryTime writes a time that can be a part of a millisecond: "<1ms", never "0ms",
// for one that is.
export function formatQueryTime(ms: number): string {
  return ms > 0 && ms < 1 ? '<1ms' : formatMilliseconds(Math.round(ms));
}

// formatSeconds writes a duration to the second: 41s, 1m 22s, 1h 2m 3s. One under a second
// has one decimal, 0.4s, and is never 0s unless it took no time.
export function formatSeconds(ms: number): string {
  const tenths = Math.round(ms / 100);
  if (tenths === 0) return ms > 0 ? '<0.1s' : '0s';
  if (tenths < 10) return `${tenths / 10}s`;
  const seconds = Math.round(ms / 1_000);
  return afterMinutes(Math.floor(seconds / 60), `${seconds % 60}s`);
}

// afterMinutes writes whole minutes, as hours and minutes from an hour on, ahead of the
// seconds that come on top of them.
function afterMinutes(minutes: number, seconds: string): string {
  if (minutes === 0) return seconds;
  if (minutes < 60) return `${minutes}m ${seconds}`;
  return `${Math.floor(minutes / 60)}h ${minutes % 60}m ${seconds}`;
}

// formatShare writes how much of whole a part is: 39%, with one decimal below 10%, 1.3%. A
// part that took some time is never 0%.
function formatShare(part: number, whole: number): string {
  const share = whole > 0 ? (100 * part) / whole : 0;
  if (share > 0 && share < 0.1) return '<0.1%';
  if (share === 0 || Math.round(share * 10) >= 100) return `${Math.round(share)}%`;
  return `${share.toFixed(1)}%`;
}

const MIB = 2 ** 20;
const GIB = 2 ** 30;

// formatMemory writes an amount of memory in MiB: 393.8 MiB.
export function formatMemory(bytes: number): string {
  return `${(bytes / MIB).toFixed(1)} MiB`;
}

// formatMemoryLimit writes a memory limit in the unit it was most likely written in: 2 GiB,
// 512 MiB, and 953.7 MiB when it is a whole number of neither.
export function formatMemoryLimit(bytes: number): string {
  if (bytes % GIB === 0) return `${bytes / GIB} GiB`;
  return bytes % MIB === 0 ? `${bytes / MIB} MiB` : formatMemory(bytes);
}

// SystemTime is what one system spent: its stages of known length added up, null
// when it has none, and whether a stage of its is unknown. A system the attempt
// has not reached has neither.
export interface SystemTime {
  milliseconds: number | null;
  unknown: boolean;
}

// TimeSplit is the time of a task's attempts, added up and split by system.
export interface TimeSplit {
  whole: number;
  systems: Record<System, SystemTime>;
  // The time of the runtime and the warehouse together, of the attempts of which nobody
  // told how it splits between the two; null when there are none. yet tells that the split
  // can still come, as every one of those attempts goes on.
  noBreakdown: { milliseconds: number; yet: boolean } | null;
  // The part of whole that went to stages of unknown length.
  unknown: number;
  // Whether whole leaves a time out that nobody recorded: how long the task waited for
  // its node's write lease, which lies before the first moment known of its first
  // attempt, or when an attempt ended, which lies after the last one.
  wholeIncomplete: boolean;
}

// splitTime adds up where the time of a task's attempts went, or gives null when
// none of them was dispatched.
export function splitTime(attempts: TaskAttempt[]): TimeSplit | null {
  let split: TimeSplit | null = null;
  for (const attempt of attempts) {
    if (!attempt.telemetry) continue;
    split ??= noTime();
    const { stages, whole_milliseconds, end_recorded_at } = attempt.telemetry;
    split.whole += whole_milliseconds;
    split.unknown += whole_milliseconds - knownTime(stages);
    split.wholeIncomplete ||= end_recorded_at === null && !isLiveAttempt(attempt);
    for (const { stage, milliseconds } of stages) {
      const system = split.systems[systemOf(stage)];
      if (milliseconds === null) {
        system.unknown = true;
        // An unknown runtime can hold warehouse time too.
        if (hasNoBreakdown(stage)) split.systems.warehouse.unknown = true;
        split.wholeIncomplete ||= stage === 'continuo_lease_wait';
      } else if (hasNoBreakdown(stage)) {
        const { milliseconds: before, yet } = split.noBreakdown ?? { milliseconds: 0, yet: true };
        split.noBreakdown = { milliseconds: before + milliseconds, yet: yet && isLiveAttempt(attempt) };
      } else {
        system.milliseconds = (system.milliseconds ?? 0) + milliseconds;
      }
    }
  }
  return split;
}

// noTime is the split that no attempt was added to yet.
function noTime(): TimeSplit {
  const none = (): SystemTime => ({ milliseconds: null, unknown: false });
  return {
    whole: 0,
    systems: { continuo: none(), Kubernetes: none(), runtime: none(), warehouse: none() },
    noBreakdown: null,
    unknown: 0,
    wholeIncomplete: false,
  };
}

// longestOf is the whole time of the longest of tasks, each given by its attempts; 0
// when no attempt was dispatched. It is what the bars beside each other are drawn to
// the scale of.
export function longestOf(tasks: Iterable<TaskAttempt[]>): number {
  let longest = 0;
  for (const attempts of tasks) longest = Math.max(longest, splitTime(attempts)?.whole ?? 0);
  return longest;
}

// hasUnknown tells a time of which some stage is unknown.
export function hasUnknown({ systems }: TimeSplit): boolean {
  return SYSTEMS.some(s => systems[s].unknown);
}

// TimeStyle is how the parts of a split are written: "exact" gives each its time to the
// millisecond, and "shares" its share of the whole first and then its time to the second.
export type TimeStyle = 'exact' | 'shares';

const FORMAT_TIME: Readonly<Record<TimeStyle, (ms: number) => string>> = { exact: formatMilliseconds, shares: formatSeconds };

// systemTimeText writes what one system spent, as a sum when nobody told all of it:
// "6.400s + unknown". Time that has no breakdown counts as the runtime's, unless it stands
// apart, as in a bar and its legend, and the warehouse says that some of it can be its. It is
// null for a system with no time to tell of, which a page shows as "—", and "unknown" for
// time of unknown length, so neither looks like a stage that took no time, which is "0ms".
export function systemTimeText(
  { systems, noBreakdown }: TimeSplit, system: System, { apart = false, style = 'exact' as TimeStyle } = {},
): string | null {
  const { milliseconds, unknown } = systems[system];
  const format = FORMAT_TIME[style];
  const mark = noBreakdown && noBreakdownMark(noBreakdown.yet);
  return [
    milliseconds !== null && format(milliseconds),
    noBreakdown && system === 'runtime' && !apart && `${format(noBreakdown.milliseconds)} (${mark})`,
    system === 'warehouse' && mark,
    unknown && 'unknown',
  ].filter(Boolean).join(' + ') || null;
}

// noBreakdownMark is the mark of a runtime that is one part, as nobody told how long its
// start, its queries and its work took. yet tells that the attempt goes on: somebody can
// still tell it.
export function noBreakdownMark(yet: boolean): string {
  return yet ? 'no breakdown yet' : 'no breakdown';
}

// runtimeAndWarehouse names the time outside the queries of a list that may lack others, and all
// of the runtime's time without a list: nobody knows how much of it the runtime worked, and how
// much a query waited.
export function runtimeAndWarehouse(runtime: RuntimeName): string {
  return `${runtime} and warehouse`;
}

// noBreakdownName is the name of a runtime that is one part: "dbt (no breakdown)".
function noBreakdownName(runtime: RuntimeName, yet: boolean): string {
  return `${runtime} (${noBreakdownMark(yet)})`;
}

// SplitPart is one part of a split: the time of a system, or the time that has no
// breakdown. time says how long it is, null when there is none to tell of. share says how
// much of the whole it is, null in the exact style and when nobody told a length.
interface SplitPart {
  kind: System | 'no breakdown';
  name: string;
  milliseconds: number;
  time: string | null;
  share: string | null;
}

// splitParts lists the parts of a split in the order in which a bar draws them and a legend
// names them: the systems, and then the time that has no breakdown. When that is all there is
// of the runtime, it stands in the runtime's place, so that the colours of Kubernetes and the
// warehouse, which are hard to tell apart, are never side by side.
export function splitParts(split: TimeSplit, runtime: RuntimeName, style: TimeStyle = 'exact'): SplitPart[] {
  const { systems, noBreakdown } = split;
  const parts = SYSTEMS.map((system): SplitPart => ({
    kind: system,
    name: systemLabel(system, runtime),
    milliseconds: systems[system].milliseconds ?? 0,
    time: systemTimeText(split, system, { apart: true, style }),
    share: shareText(split, systems[system].milliseconds, style),
  }));
  if (!noBreakdown) return parts;
  const { milliseconds, yet } = noBreakdown;
  const apart: SplitPart = {
    kind: 'no breakdown',
    name: noBreakdownName(runtime, yet),
    milliseconds,
    time: FORMAT_TIME[style](milliseconds),
    share: shareText(split, milliseconds, style),
  };
  const runtimeHasTime = parts.some(part => part.kind === 'runtime' && part.time !== null);
  return runtimeHasTime ? [...parts, apart] : parts.map(part => (part.kind === 'runtime' ? apart : part));
}

// unknownAmount is the time that went to stages of unknown length, written like a part of
// split; null when they took no time that anybody knows of.
export function unknownAmount(split: TimeSplit, style: TimeStyle): Pick<SplitPart, 'time' | 'share'> | null {
  const { unknown } = split;
  return unknown > 0 ? { time: FORMAT_TIME[style](unknown), share: shareText(split, unknown, style) } : null;
}

function shareText({ whole }: TimeSplit, milliseconds: number | null, style: TimeStyle): string | null {
  return style === 'shares' && milliseconds !== null ? formatShare(milliseconds, whole) : null;
}

// PartKind is what a part of a bar shows: a part of a split, or time of which nobody told
// where it went.
export type PartKind = SplitPart['kind'] | 'unknown';

// partClass is the class of a part's colour.
export function partClass(kind: PartKind): string {
  return `stage-part--${kind.toLowerCase().replace(' ', '-')}`;
}

// BarPart is one part of a bar: how much of the bar it takes, and what it says.
// A part that is unknown is drawn hollow, also when it has no length.
export interface BarPart {
  kind: PartKind;
  milliseconds: number;
  text: string;
  current: boolean;
}

// stageParts lays an attempt's stages out as the parts of its bar, in the order
// they happened. Unknown stages that follow each other are one part, since only
// the time they took together is known. The continuo lease wait is a part of its own
// when it is unknown: it lies before the whole time, so it has no length there. When
// the unknown stages are not all next to each other, nobody told how much of the
// unknown time each part took: every part is drawn as long as the others and its
// text gives no number. live tells that the attempt goes on, and runtime names its node's
// runtime.
export function stageParts({ stages, whole_milliseconds }: AttemptTelemetry, live: boolean, runtime: RuntimeName): BarPart[] {
  const runs: StageTime[][] = [];
  for (const s of stages) {
    const last = runs[runs.length - 1];
    if (last && isUnknownInside(last[0]) && isUnknownInside(s)) last.push(s);
    else runs.push([s]);
  }
  const unknownRuns = runs.filter(run => isUnknownInside(run[0])).length;
  const eachUnknown = (whole_milliseconds - knownTime(stages)) / unknownRuns;
  return runs.map((run): BarPart => {
    const [first] = run;
    if (first.milliseconds !== null) {
      return {
        kind: partKindOf(first.stage),
        milliseconds: first.milliseconds,
        text: stageText(first, live, runtime),
        current: first.state === 'current',
      };
    }
    const together = run.length > 1 && unknownRuns === 1 ? ` (${formatMilliseconds(eachUnknown)} together)` : '';
    return {
      kind: 'unknown',
      milliseconds: isUnknownInside(first) ? eachUnknown : 0,
      text: `${inWords(run.map(s => stageName(s, live, runtime)))} unknown${together}`,
      current: false,
    };
  });
}

// partKindOf is what the part of a stage of known length shows.
export function partKindOf(stage: string): PartKind {
  return hasNoBreakdown(stage) ? 'no breakdown' : systemOf(stage);
}

// systemParts lays the time of a task's attempts out as the parts of its bar: every part of
// their split that has a time, and then the time that went to stages of unknown length.
// currentStage is the stage the task is in now, null when it is in none, runtime names
// the runtime of its node, and style says how the parts are written.
export function systemParts(
  split: TimeSplit, currentStage: string | null, runtime: RuntimeName, style: TimeStyle = 'exact',
): BarPart[] {
  const currentKind = currentStage && partKindOf(currentStage);
  const part = (kind: PartKind, milliseconds: number, text: string): BarPart => {
    const current = kind === currentKind;
    return { kind, milliseconds, text: `${text}${current ? ' so far' : ''}`, current };
  };
  const amountText = ({ share, time }: Pick<SplitPart, 'time' | 'share'>) => [share, time].filter(Boolean).join(' · ');
  const parts = splitParts(split, runtime, style)
    .filter(({ time }) => time !== null)
    .map(({ kind, name, milliseconds, ...amount }) => part(kind, milliseconds, `${name} ${amountText(amount)}`));
  if (hasUnknown(split)) {
    const amount = unknownAmount(split, style);
    const text = amount ? `stages of unknown length ${amountText(amount)}` : 'a stage of unknown length';
    parts.push(part('unknown', split.unknown, text));
  }
  return parts;
}

// currentStageOf is the stage an attempt is in now, null when it has ended or
// nobody told.
export function currentStageOf(attempt: TaskAttempt | undefined): string | null {
  return attempt?.telemetry?.stages.find(s => s.state === 'current')?.stage ?? null;
}

// hasContinuoLeaseWait tells whether a task, given by its attempts, has a continuo lease wait.
// Only its first attempt can have one, and a test's has none.
export function hasContinuoLeaseWait(attempts: TaskAttempt[]): boolean {
  return attempts.some(a => a.telemetry?.stages.some(s => s.stage === 'continuo_lease_wait'));
}

// stageName is a stage's name as it reads where its time stands, known or not. A runtime
// that is one part gets its mark, which is another one while the attempt goes on (live).
export function stageName({ stage }: StageTime, live: boolean, runtime: RuntimeName): string {
  return hasNoBreakdown(stage) ? noBreakdownName(runtime, live) : stageLabel(stage, runtime);
}

// stageTimeText writes how long a stage took: "unknown" when nobody told, and
// "so far" beside the time of the stage the attempt is in.
export function stageTimeText({ state, milliseconds }: StageTime): string {
  if (milliseconds === null) return 'unknown';
  return `${formatMilliseconds(milliseconds)}${state === 'current' ? ' so far' : ''}`;
}

// stageText writes a stage's name and its time: "Kubernetes start 2.980s".
export function stageText(s: StageTime, live: boolean, runtime: RuntimeName): string {
  return `${stageName(s, live, runtime)} ${stageTimeText(s)}`;
}

// wholeTimeText writes the whole time of the attempts split adds up: "so far" while
// the newest of them goes on, and "+ unknown" when it leaves a time out that nobody
// recorded.
export function wholeTimeText({ whole, wholeIncomplete }: TimeSplit, live: boolean, style: TimeStyle = 'exact'): string {
  return `${FORMAT_TIME[style](whole)}${live ? ' so far' : ''}${wholeIncomplete ? ' + unknown' : ''}`;
}

// Stretch is a part of an attempt's whole time, in milliseconds from its start.
export interface Stretch {
  start: number;
  length: number;
}

// stagesOnAxis tells where each stage of an attempt lies in the whole time. An unknown
// stage lies somewhere in the stretch it gets, which is as long as all the unknown
// stages took together. null is a stage with no place to show: one that took no time,
// the continuo lease wait nobody recorded, and a stage with unknown ones both before and
// after it.
export function stagesOnAxis(telemetry: AttemptTelemetry): (Stretch | null)[] {
  const { stages, whole_milliseconds } = telemetry;
  return stages.map((s, i) => {
    const isUnknown = isUnknownInside(s);
    const start = isUnknown ? knownTime(stages.slice(0, i)) : startOnAxis(telemetry, i);
    const length = isUnknown ? whole_milliseconds - knownTime(stages) : s.milliseconds;
    return length && start !== null ? { start, length } : null;
  });
}

// startOnAxis tells when the stage at index i of an attempt starts in the whole time. It is null
// when nobody knows: with unknown stages both before it and from it on, nobody told how long
// those before it took.
export function startOnAxis({ stages, whole_milliseconds }: AttemptTelemetry, i: number): number | null {
  const start = knownTime(stages.slice(0, i));
  if (!stages.slice(0, i).some(isUnknownInside)) return start;
  return stages.slice(i).some(isUnknownInside) ? null : start + whole_milliseconds - knownTime(stages);
}

// knownTime adds up the stages of known length.
export function knownTime(stages: StageTime[]): number {
  return stages.reduce((sum, s) => sum + (s.milliseconds ?? 0), 0);
}

const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const AXIS_STEPS = [
  1, 2, 5, 10, 20, 50, 100, 200, 500,
  ...[1, 2, 5, 10, 15, 30].map(n => n * SECOND),
  ...[1, 2, 5, 10, 15, 30].map(n => n * MINUTE),
  ...[1, 2, 3, 6, 12, 24].map(n => n * HOUR),
];

// axisTicks places round times along the time up to end, at most six, step milliseconds apart.
// The first one is 0, or the first one after from.
export function axisTicks(end: number, from = 0): { step: number; ticks: { at: number; label: string }[] } {
  const length = end - from;
  const step = AXIS_STEPS.find(s => length / s <= 5) ?? DAY * Math.ceil(length / (5 * DAY));
  const ticks = [];
  for (let at = Math.ceil(from / step) * step; at <= end; at += step) ticks.push({ at, label: tickLabel(at) });
  return { step, ticks };
}

// tickLabel writes a round time with no part of 0 at its end: "1m", not "1m 0s", and "23.5s".
function tickLabel(ms: number): string {
  if (ms === 0) return '0';
  if (ms < SECOND) return `${ms}ms`;
  return afterMinutes(Math.floor(ms / MINUTE), `${(ms % MINUTE) / SECOND}s`).replace(/( 0[ms])+$/, '');
}

// tickEdge keeps the label of a tick at either end of an axis from standing out of it.
export function tickEdge(part: number, whole: number): string {
  if (part <= 0.1 * whole) return ' axis-tick--start';
  return part > 0.9 * whole ? ' axis-tick--end' : '';
}

// percent is part of whole as a CSS width or offset, 0 when there is no whole yet.
export function percent(part: number, whole: number): string {
  return `${whole > 0 ? (100 * part) / whole : 0}%`;
}

// isUnknownInside tells a stage of unknown length that gets a place in the whole time:
// any but the continuo lease wait, which lies before it.
function isUnknownInside({ stage, milliseconds }: StageTime): boolean {
  return milliseconds === null && stage !== 'continuo_lease_wait';
}

// inWords writes a list as a sentence does: "a, b and c".
function inWords(words: string[]): string {
  if (words.length < 2) return words.join('');
  return `${words.slice(0, -1).join(', ')} and ${words[words.length - 1]}`;
}
