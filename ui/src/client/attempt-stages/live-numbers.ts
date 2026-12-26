import type { AttemptStage } from '../../server/generated/vocabulary.gen';
import { isLiveAttempt } from '../detail-page-helpers';
import type { AttemptQueries, AttemptTelemetry, LiveTelemetry, StageTime, TaskAttempt } from '../types';
import { knownTime } from './stages';

// LATE_MS is how much of the runtime's time the live numbers may leave out before the page
// says that nobody told how it splits. The numbers come every second and the answer of
// run-controller every five, so less than this is no sign that the numbers stay away.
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
  const told = split ? { ...telemetry, ...withSplit(telemetry, split, live.stage) } : telemetry;
  const isRuntimeOver = told.stages.some(({ stage }) => stage === 'continuo_end');
  return {
    ...attempt,
    telemetry: {
      ...told,
      cpu_time_milliseconds: live.cpu_time_milliseconds,
      memory_peak_bytes: live.memory_peak_bytes,
      query_count: split && liveQueries(live).total_count,
      live: isRuntimeOver ? { ...live, waiting: null } : live,
    },
  };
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
// split, the rest of it came after the pod told split. When that is long, it is runtime with
// no breakdown. When it is short, the next numbers tell it while the runtime goes on, and once
// the runtime is over it counts as the stage the pod was in, so that no time is left out.
function withSplit(
  { stages, whole_milliseconds }: AttemptTelemetry, split: StageTime[], inPod: AttemptStage,
): Pick<AttemptTelemetry, 'stages' | 'whole_milliseconds'> {
  const runtime = stages.find(({ stage }) => stage === 'runtime');
  const end = stages.find(({ stage }) => stage === 'continuo_end')
    ?? (inPod === 'continuo_end' ? ended('continuo_end', 0) : undefined);
  const since = Math.max(0, (runtime?.milliseconds ?? 0) - knownTime(split));
  const isLong = inPod !== 'continuo_end' && since > LATE_MS;

  const all = [...stages.filter(({ stage }) => stage !== 'runtime' && stage !== 'continuo_end'), ...split];
  if (isLong) all.push(ended('runtime', since));
  if (end) all.push(end);
  const now = isLong || end ? all[all.length - 1].stage : inPod;
  const told = all.map((s): StageTime => {
    if (s.milliseconds === null) return s;
    const more = end && !isLong && s.stage === inPod ? since : 0;
    return { stage: s.stage, state: s.stage === now ? 'current' : 'ended', milliseconds: s.milliseconds + more };
  });
  return { stages: told, whole_milliseconds: whole_milliseconds - knownTime(stages) + knownTime(told) };
}

function ended(stage: AttemptStage, milliseconds: number): StageTime {
  return { stage, state: 'ended', milliseconds };
}
