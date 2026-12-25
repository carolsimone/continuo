import { isLiveAttempt, latestAttempt } from '../detail-page-helpers';
import type { TaskAttempt } from '../types';
import StageBar from './StageBar';
import {
  currentStageOf, percent, splitTime, stageLabel, stageParts, systemParts, wholeTimeText, type BarPart, type TimeSplit,
} from './stages';

// AttemptTime is an attempt's Time cell: a bar of its stages, in the order they
// happened, and its whole time. The bar fills the attempt's share of longest, the
// whole time of the longest attempt beside it.
export function AttemptTime({ attempt, longest }: { attempt: TaskAttempt; longest: number }) {
  const { telemetry } = attempt;
  return (
    <Time
      attempts={[attempt]}
      longest={longest}
      partsOf={() => (telemetry ? stageParts(telemetry, isLiveAttempt(attempt)) : [])}
    />
  );
}

// TaskTime is a task's Time cell: the time of all its attempts added up, and a bar
// of it split by system. The bar fills the task's share of longest, the time of the
// longest task beside it.
export function TaskTime({ attempts, longest }: { attempts: TaskAttempt[]; longest: number }) {
  return (
    <Time
      attempts={attempts}
      longest={longest}
      partsOf={split => systemParts(split, currentStageOf(latestAttempt(attempts)))}
    />
  );
}

// Time shows a bar and, beside it, the whole time in words: "so far" while the
// newest attempt goes on, with the stage it is in, "+ unknown" when nobody recorded
// the continuo lease wait, which the whole time then leaves out, and how many attempts
// it adds up. It is a dash when no attempt was dispatched.
function Time({ attempts, longest, partsOf }: {
  attempts: TaskAttempt[];
  longest: number;
  partsOf: (split: TimeSplit) => BarPart[];
}) {
  const split = splitTime(attempts);
  const newest = latestAttempt(attempts);
  if (!split || !newest) return <span className="nodes-dash">—</span>;
  const live = isLiveAttempt(newest);
  const notes: string[] = [];
  if (live) {
    const stage = currentStageOf(newest);
    notes.push(stage ? `in ${stageLabel(stage)}` : 'current stage unknown');
  }
  if (attempts.length > 1) notes.push(`${attempts.length} attempts`);
  return (
    <div className="time-cell">
      <div className="time-cell__track">
        <StageBar parts={partsOf(split)} width={percent(split.whole, longest)} />
      </div>
      <div className="time-cell__text">
        <b>{wholeTimeText(split, live)}</b>
        {notes.map(note => ` · ${note}`)}
      </div>
    </div>
  );
}
