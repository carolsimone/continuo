import type { AttemptStage } from '../../server/generated/vocabulary.gen';
import type { AttemptLiveNumbers } from '../../server/shared/live-numbers';
import { isLiveAttempt } from '../detail-page-helpers';
import type { LiveNews } from '../live-output/live-output';
import type { AttemptQueries, AttemptTelemetry, LiveTelemetry, NodeRun, StageTime, TaskAttempt } from '../types';
import { gotToRuntime, knownTime } from './stages';

// LATE_MS is how much of the runtime's time the live numbers may leave out before a page
// says that nobody told how it splits. A pod tells them every second, a page has the newest
// ones at least every five, and it asks run-controller at least that often, so less than this
// is no sign that the numbers stay away.
const LATE_MS = 10_000;

// withLiveNumbers is an attempt that runs with what its pod told last. run-controller tells
// how the time of the runtime splits up only once the attempt has ended, and one stage for
// all of it until then: the stages the pod tells take the place of that one. A pod that does
// not tell the split says which stage it is in but not for how long, so the stages stay as
// run-controller tells them. What the main container used so far and the queries that ended
// so far come from the pod too. No query runs once the runtime is over, also when only
// run-controller tells that it is. An attempt that has ended is as run-controller tells it.
export function withLiveNumbers(attempt: TaskAttempt, live: LiveTelemetry): TaskAttempt {
  const { telemetry } = attempt;
  if (!telemetry || !isLiveAttempt(attempt)) return attempt;
  const split = runtimeSplit(live);
  const merged = split ? { ...telemetry, ...withSplit(telemetry, split, live.stage) } : telemetry;
  const isRuntimeOver = merged.stages.some(({ stage }) => stage === 'continuo_end');
  return {
    ...attempt,
    telemetry: {
      ...merged,
      cpu_time_milliseconds: live.cpu_time_milliseconds,
      memory_peak_bytes: live.memory_peak_bytes,
      query_count: split && liveQueries(live).total_count,
      live: isRuntimeOver ? { ...live, waiting: null } : live,
    },
  };
}

// LiveByAttempt are the last live numbers of the attempts of a run, each under its keyOf.
export type LiveByAttempt = ReadonlyMap<string, AttemptLiveNumbers>;

function keyOf({ task_id, attempt }: { task_id: string; attempt: number }): string {
  return `${task_id}/${attempt}`;
}

// addLiveNumbers adds what a read told of the attempts of a run (told) to what was known of
// them. Of two numbers of one attempt the newer stay, as an answer can come after the one to a
// later read. An attempt the answer leaves out keeps its last ones as long as it goes on in
// attempts: its end reaches execution-controller before run-controller tells it.
export function addLiveNumbers(known: LiveByAttempt, told: AttemptLiveNumbers[], attempts: TaskAttempt[]): LiveByAttempt {
  const goOn = new Set(attempts.filter(isLiveAttempt).map(keyOf));
  const newest = new Map([...known].filter(([key]) => goOn.has(key)));
  for (const numbers of told) {
    const before = known.get(keyOf(numbers));
    const isOlder = before?.at && numbers.at && numbers.at < before.at;
    newest.set(keyOf(numbers), isOlder ? before : numbers);
  }
  return newest;
}

// withLiveNumbersOf is attempts with the live numbers known of each (see withLiveNumbers). An
// attempt nobody told any of stays as run-controller tells it.
export function withLiveNumbersOf(attempts: TaskAttempt[], known: LiveByAttempt): TaskAttempt[] {
  return attempts.map((attempt) => {
    const live = known.get(keyOf(attempt));
    return live ? withLiveNumbers(attempt, live) : attempt;
  });
}

// Progress is how far an attempt has got.
enum Progress { NotInRuntime, InRuntime, RuntimeOver, Ended }

// aheadOfHistory names what the live output told of an attempt (news) that the history of its
// node (runs) does not say yet: that it got to its runtime, that its runtime is over or that it
// has ended. Each of these, of each attempt, has a name of its own, so a caller sees that there
// is something new. null when the history is as far, or has no such task.
export function aheadOfHistory(runs: NodeRun[], news: LiveNews | null): string | null {
  const run = news && runs.find(r => r.task_id === news.taskId);
  if (!run) return null;
  const { taskId, attempt, numbers, hasEnded } = news;
  const told = hasEnded ? Progress.Ended : progressIn(numbers ? [numbers] : []);
  const inHistory = progressInHistory(run.attempts?.find(a => a.attempt === attempt));
  return told > inHistory ? `${taskId}/${attempt}: ${Progress[told]}` : null;
}

// progressInHistory is how far the history says that an attempt has got. attempt is undefined
// while the history does not hold it.
function progressInHistory(attempt: TaskAttempt | undefined): Progress {
  if (attempt && !isLiveAttempt(attempt)) return Progress.Ended;
  return progressIn(attempt?.telemetry?.stages ?? []);
}

// progressIn is how far an attempt that has not ended has got, by the stages it has got to.
function progressIn(stages: { stage: AttemptStage }[]): Progress {
  if (stages.some(({ stage }) => stage === 'continuo_end')) return Progress.RuntimeOver;
  return gotToRuntime(stages) ? Progress.InRuntime : Progress.NotInRuntime;
}

// liveQueries is the query list of an attempt that runs, as the query list of one that ended
// is told. It is lost when queries were counted and none is listed: a restart of the worker
// may have cost the list some of them.
export function liveQueries({ queries, query_totals: totals }: LiveTelemetry): AttemptQueries {
  const total_count = totals.reduce((sum, { count }) => sum + count, 0);
  return { state: queries.length === 0 && total_count > 0 ? 'lost' : 'listed', queries, total_count, totals };
}

// runtimeSplit lists the stages of the runtime the attempt has got to, or gives null when its
// pod does not tell how the time of the runtime splits up. The first query starts the
// warehouse time, and the node's code the runtime work, however short they are.
function runtimeSplit(live: LiveTelemetry): StageTime[] | null {
  const { stage, runtime_start_milliseconds: start, warehouse_time_milliseconds: warehouse, runtime_work_milliseconds: work } = live;
  if (start === null || warehouse === null) return null;
  const split = [ended('runtime_start', start)];
  if (stage === 'warehouse_time' || liveQueries(live).total_count > 0) split.push(ended('warehouse_time', warehouse));
  if (stage === 'runtime_work' || work !== null) split.push(ended('runtime_work', work ?? 0));
  return split;
}

// withSplit puts split in the place of the one stage of the runtime, for an attempt whose pod
// was in the stage inPod when it told split. run-controller can know less than the pod, as its
// answer is older: a stage before the runtime is then over. Where its runtime is longer than
// split, the rest of it came after the pod told split. When the pod told that the runtime had
// exited, that rest is continuo end. When it had not, a long rest is runtime with no
// breakdown. A short one is left to the next numbers while the runtime goes on, and counts as
// the stage the pod was in once the runtime is over, so that no time is left out.
function withSplit(
  { stages, whole_milliseconds }: AttemptTelemetry, split: StageTime[], inPod: AttemptStage,
): Pick<AttemptTelemetry, 'stages' | 'whole_milliseconds'> {
  const runtime = stages.find(({ stage }) => stage === 'runtime');
  const end = stages.find(({ stage }) => stage === 'continuo_end')
    ?? (inPod === 'continuo_end' ? ended('continuo_end', 0) : undefined);
  const rest = Math.max(0, (runtime?.milliseconds ?? 0) - knownTime(split));
  const restHasNoBreakdown = inPod !== 'continuo_end' && rest > LATE_MS;

  const all = [...stages.filter(({ stage }) => stage !== 'runtime' && stage !== 'continuo_end'), ...split];
  if (restHasNoBreakdown) all.push(ended('runtime', rest));
  if (end) all.push(end);
  const now = restHasNoBreakdown || end ? all[all.length - 1].stage : inPod;
  const shown = all.map((s): StageTime => {
    if (s.milliseconds === null) return s;
    const more = end && !restHasNoBreakdown && s.stage === inPod ? rest : 0;
    return { stage: s.stage, state: s.stage === now ? 'current' : 'ended', milliseconds: s.milliseconds + more };
  });
  return { stages: shown, whole_milliseconds: whole_milliseconds - knownTime(stages) + knownTime(shown) };
}

function ended(stage: AttemptStage, milliseconds: number): StageTime {
  return { stage, state: 'ended', milliseconds };
}
