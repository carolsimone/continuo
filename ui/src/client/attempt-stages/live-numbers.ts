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
// all of it until then: the stages the pod tells take the place of that one, and the pod says
// which stage the attempt is in. What the main container used so far and the queries that
// ended so far come with them. An attempt that has ended is as run-controller tells it.
export function withLiveNumbers(attempt: TaskAttempt, live: LiveTelemetry): TaskAttempt {
  const { telemetry } = attempt;
  if (!telemetry || !isLiveAttempt(attempt)) return attempt;
  const split = runtimeSplit(live);
  return {
    ...attempt,
    telemetry: {
      ...telemetry,
      ...withRuntime(telemetry, split, live.stage),
      cpu_time_milliseconds: live.cpu_time_milliseconds,
      memory_peak_bytes: live.memory_peak_bytes,
      query_count: split && liveQueries(live).total_count,
      live,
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

// withRuntime puts split in the place of the one stage of the runtime, for an attempt whose
// pod is in the stage inPod. The time since the pod told it is the continuo end when the
// runtime has exited, and runtime with no breakdown when it is long. Without a split the one
// stage stays, as long as run-controller tells. run-controller can know less than the pod, as
// its answer is older: a stage before the one the pod is in is then over.
function withRuntime(
  { stages, whole_milliseconds }: AttemptTelemetry, split: StageTime[] | null, inPod: AttemptStage,
): Pick<AttemptTelemetry, 'stages' | 'whole_milliseconds'> {
  const runtime = stages.find(({ stage }) => stage === 'runtime');
  const end = stages.find(({ stage }) => stage === 'continuo_end');
  const inRuntime = split ?? [runtime ?? ended('runtime', 0)];
  const since = Math.max(0, (runtime?.milliseconds ?? 0) - knownTime(inRuntime));
  const after: StageTime[] = [];
  if (inPod !== 'continuo_end' && since > LATE_MS) after.push(ended('runtime', since));
  if (end) after.push(end);
  else if (inPod === 'continuo_end') after.push(ended('continuo_end', since));

  const now = after[after.length - 1]?.stage ?? inPod;
  const all = [...stages.filter(s => s !== runtime && s !== end), ...inRuntime, ...after];
  return {
    stages: all.map(s => (s.state === 'unknown' ? s : { ...s, state: s.stage === now ? 'current' : 'ended' })),
    whole_milliseconds: whole_milliseconds - knownTime(stages) + knownTime(all),
  };
}

function ended(stage: AttemptStage, milliseconds: number): StageTime {
  return { stage, state: 'ended', milliseconds };
}
