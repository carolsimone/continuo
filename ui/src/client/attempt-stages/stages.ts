import { formatDuration } from '../node-helpers';
import type { AttemptTelemetry, StageTime, TaskAttempt } from '../types';

// The systems an attempt's time is split by: continuo, Kubernetes and the
// node's runtime.
export type System = 'continuo' | 'Kubernetes' | 'runtime';
export const SYSTEMS: readonly System[] = ['continuo', 'Kubernetes', 'runtime'];

// stageLabel is a stage's name as people read it, such as "Kubernetes start".
export function stageLabel(stage: string): string {
  return stage.replace(/_/g, ' ').replace('kubernetes', 'Kubernetes');
}

// systemOf is the system that spends a stage's time, which the stage is named
// after. A stage of neither continuo nor Kubernetes runs in the node's main
// container, so it is the runtime's, also when a newer server named it.
export function systemOf(stage: string): System {
  if (stage.startsWith('continuo_')) return 'continuo';
  if (stage.startsWith('kubernetes_')) return 'Kubernetes';
  return 'runtime';
}

// formatMilliseconds writes a duration to the millisecond: 850ms, 41.027s,
// 1m 22.310s, 1h 2m 3.004s.
export function formatMilliseconds(ms: number): string {
  if (ms < 1_000) return `${ms}ms`;
  const seconds = `${((ms % 60_000) / 1_000).toFixed(3)}s`;
  const minutes = Math.floor(ms / 60_000);
  if (minutes === 0) return seconds;
  if (minutes < 60) return `${minutes}m ${seconds}`;
  return `${Math.floor(minutes / 60)}h ${minutes % 60}m ${seconds}`;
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
  // The part of whole that went to stages of unknown length.
  unknown: number;
  // Whether nobody recorded how long the task waited for its node's write lease.
  // That wait lies before the first moment known of its first attempt, so whole
  // leaves it out.
  continuoLeaseWaitUnknown: boolean;
}

// splitTime adds up where the time of a task's attempts went, or gives null when
// none of them was dispatched.
export function splitTime(attempts: TaskAttempt[]): TimeSplit | null {
  const kept = attempts.flatMap(a => a.telemetry ?? []);
  if (kept.length === 0) return null;
  const systems: Record<System, SystemTime> = {
    continuo: { milliseconds: null, unknown: false },
    Kubernetes: { milliseconds: null, unknown: false },
    runtime: { milliseconds: null, unknown: false },
  };
  const split: TimeSplit = { whole: 0, systems, unknown: 0, continuoLeaseWaitUnknown: false };
  for (const { stages, whole_milliseconds } of kept) {
    split.whole += whole_milliseconds;
    split.unknown += whole_milliseconds;
    for (const { stage, milliseconds } of stages) {
      const system = systems[systemOf(stage)];
      if (milliseconds === null) {
        system.unknown = true;
        split.continuoLeaseWaitUnknown ||= stage === 'continuo_lease_wait';
      } else {
        system.milliseconds = (system.milliseconds ?? 0) + milliseconds;
        split.unknown -= milliseconds;
      }
    }
  }
  return split;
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

// systemTimeText writes what one system spent. A system with no stage reads "—"
// and one of unknown length "unknown", so neither looks like a stage that took no
// time, which reads "0ms".
export function systemTimeText({ milliseconds, unknown }: SystemTime): string {
  if (milliseconds === null) return unknown ? 'unknown' : '—';
  return `${formatMilliseconds(milliseconds)}${unknown ? ' + unknown' : ''}`;
}

// BarPart is one part of a bar: how much of the bar it takes, and what it says.
// A part that is unknown is drawn hollow, also when it has no length.
export interface BarPart {
  system: System | 'unknown';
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
// text gives no number. live tells that the attempt goes on.
export function stageParts({ stages, whole_milliseconds }: AttemptTelemetry, live: boolean): BarPart[] {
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
        system: systemOf(first.stage),
        milliseconds: first.milliseconds,
        text: stageText(first, live),
        current: first.state === 'current',
      };
    }
    const together = run.length > 1 && unknownRuns === 1 ? ` (${formatMilliseconds(eachUnknown)} together)` : '';
    return {
      system: 'unknown',
      milliseconds: isUnknownInside(first) ? eachUnknown : 0,
      text: `${inWords(run.map(s => stageName(s, live)))} unknown${together}`,
      current: false,
    };
  });
}

// systemParts lays the time of a task's attempts out as the parts of its bar: one
// per system, in a fixed order, and then the time that went to stages of unknown
// length. currentStage is the stage the task is in now, null when it is in none.
export function systemParts(split: TimeSplit, currentStage: string | null): BarPart[] {
  const { systems, unknown } = split;
  const parts = SYSTEMS.filter(s => systems[s].milliseconds !== null || systems[s].unknown).map((system): BarPart => {
    const current = currentStage !== null && systemOf(currentStage) === system;
    const text = `${system} ${systemTimeText(systems[system])}${current ? ' so far' : ''}`;
    return { system, milliseconds: systems[system].milliseconds ?? 0, text, current };
  });
  if (hasUnknown(split)) {
    const text = unknown > 0 ? `stages of unknown length ${formatMilliseconds(unknown)}` : 'a stage of unknown length';
    parts.push({ system: 'unknown', milliseconds: unknown, text, current: false });
  }
  return parts;
}

// currentStageOf is the stage an attempt is in now, null when it has ended or
// nobody told.
export function currentStageOf(attempt: TaskAttempt | undefined): string | null {
  return attempt?.telemetry?.stages.find(s => s.state === 'current')?.stage ?? null;
}

// stageName is a stage's name as it reads where its time stands, known or not. A runtime
// that is one part gets the mark "no breakdown" once its attempt has ended: nobody told
// how long its start, its queries and its work took. While the attempt goes on (live) it
// has no mark, also when it has exited: its split comes with the end of the attempt.
export function stageName({ stage }: StageTime, live: boolean): string {
  return `${stageLabel(stage)}${stage === 'runtime' && !live ? ' (no breakdown)' : ''}`;
}

// stageTimeText writes how long a stage took: "unknown" when nobody told, and
// "so far" beside the time of the stage the attempt is in.
export function stageTimeText({ state, milliseconds }: StageTime): string {
  if (milliseconds === null) return 'unknown';
  return `${formatMilliseconds(milliseconds)}${state === 'current' ? ' so far' : ''}`;
}

// stageText writes a stage's name and its time: "Kubernetes start 2.980s".
export function stageText(s: StageTime, live: boolean): string {
  return `${stageName(s, live)} ${stageTimeText(s)}`;
}

// wholeTimeText writes the whole time of the attempts split adds up: "so far" while
// the newest of them goes on, and "+ unknown" when it leaves out the continuo lease
// wait.
export function wholeTimeText({ whole, continuoLeaseWaitUnknown }: TimeSplit, live: boolean): string {
  return `${formatMilliseconds(whole)}${live ? ' so far' : ''}${continuoLeaseWaitUnknown ? ' + unknown' : ''}`;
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
export function stagesOnAxis({ stages, whole_milliseconds }: AttemptTelemetry): (Stretch | null)[] {
  const unknown = whole_milliseconds - knownTime(stages);
  return stages.map((s, i) => {
    const start = knownTime(stages.slice(0, i));
    const length = isUnknownInside(s) ? unknown : s.milliseconds;
    if (!length) return null;
    if (isUnknownInside(s) || !stages.slice(0, i).some(isUnknownInside)) return { start, length };
    return stages.slice(i).some(isUnknownInside) ? null : { start: start + unknown, length };
  });
}

// knownTime adds up the stages of known length.
function knownTime(stages: StageTime[]): number {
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

// axisTicks places round times along the whole time, at most six with the one at 0,
// step milliseconds apart.
export function axisTicks(whole: number): { step: number; ticks: { at: number; label: string }[] } {
  const step = AXIS_STEPS.find(s => whole / s <= 5) ?? DAY * Math.ceil(whole / (5 * DAY));
  const ticks = [];
  for (let at = 0; at <= whole; at += step) ticks.push({ at, label: tickLabel(at) });
  return { step, ticks };
}

// tickLabel writes a round time with no part of 0: "1m", not "1m 0s".
function tickLabel(ms: number): string {
  if (ms === 0) return '0';
  return ms < SECOND ? `${ms}ms` : formatDuration(ms / SECOND).replace(/ 0[ms]$/, '');
}

// percent is part of whole as a CSS width or offset, 0 when there is no whole yet.
export function percent(part: number, whole: number): string {
  return `${whole > 0 ? (100 * part) / whole : 0}%`;
}

// isUnknownInside tells a stage of unknown length that lies in the whole time:
// any but the continuo lease wait, which lies before it.
function isUnknownInside({ stage, milliseconds }: StageTime): boolean {
  return milliseconds === null && stage !== 'continuo_lease_wait';
}

// inWords writes a list as a sentence does: "a, b and c".
function inWords(words: string[]): string {
  if (words.length < 2) return words.join('');
  return `${words.slice(0, -1).join(', ')} and ${words[words.length - 1]}`;
}
