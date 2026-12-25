import { isLiveAttempt } from '../detail-page-helpers';
import type { StageTime, TaskAttempt } from '../types';
import SystemsLegend from './SystemsLegend';
import {
  axisTicks, formatMilliseconds, percent, splitTime, stageLabel, stageName, stagesOnAxis, stageText, stageTimeText,
  systemOf, wholeTimeText, type Stretch,
} from './stages';

// StagesCard lists the stages of one attempt in the order they happened, each with
// its time and a bar where it lies in the whole time, and names the attempt's pod and
// the machine it ran on. When the task's first attempt has a continuo lease wait, the
// card of a later attempt says that only the first one has it. An attempt that was
// never dispatched has no card.
export default function StagesCard({ attempt, taskHasContinuoLeaseWait }: {
  attempt: TaskAttempt;
  taskHasContinuoLeaseWait: boolean;
}) {
  const { telemetry } = attempt;
  const split = splitTime([attempt]);
  if (!telemetry || !split) return null;
  const { stages, whole_milliseconds: whole } = telemetry;
  const live = isLiveAttempt(attempt);
  const places = stagesOnAxis(telemetry);
  const { step, ticks } = axisTicks(whole);
  return (
    <div className="stages-card">
      <div className="stages-card__head">
        <span className="section-header__title">Stages</span>
        <span className="section-header__count">{stages.length}</span>
        <span className="stages-card__what">{`attempt ${attempt.attempt + 1} · ${wholeTimeText(split, live)}`}</span>
        <SystemsLegend split={split} />
      </div>
      <div className="stages-grid">
        <div className="stages-axis" aria-hidden="true">
          <span>stage</span>
          <span className="stages-axis__time">time</span>
          <div className="stages-axis__ticks">
            {ticks.map(({ at, label }) => (
              <span key={at} className={`stages-axis__tick${tickEdge(at, whole)}`} style={{ left: percent(at, whole) }}>
                {label}
              </span>
            ))}
          </div>
        </div>
        <ol className="stages-list">
          {attempt.attempt > 0 && taskHasContinuoLeaseWait && (
            <li className="stage-row">
              <span className="stage-row__name">{stageLabel('continuo_lease_wait')}</span>
              <span className="stage-row__time">—</span>
              <span className="stage-row__track">first attempt only</span>
            </li>
          )}
          {stages.map((s, i) => (
            <li
              key={s.stage}
              className={`stage-row${s.state === 'current' ? ' stage-row--current' : ''}`}
              aria-current={s.state === 'current' ? 'step' : undefined}
            >
              <span className="stage-row__name">{stageName(s, live)}</span>
              <span className="stage-row__time">{stageTimeText(s)}</span>
              <span className="stage-row__track" style={{ backgroundSize: `${percent(step, whole)} 100%` }}>
                {s.stage === 'continuo_lease_wait' && s.milliseconds === null
                  ? 'not recorded, so the whole time leaves it out'
                  : <StageOnAxis stage={s} place={places[i]} whole={whole} live={live} />}
              </span>
            </li>
          ))}
        </ol>
      </div>
      {split.unknown > 0 && (
        <p className="stages-card__note">
          {split.continuoLeaseWaitUnknown ? 'The other stages' : 'The stages'} marked unknown
          took {formatMilliseconds(split.unknown)} together{live && ' so far'}.
        </p>
      )}
      <div className="stages-card__where">
        pod <code>{telemetry.pod_name ?? '—'}</code>
        <span className="stages-card__sep"> · </span>
        machine <code>{telemetry.machine_name ?? '—'}</code>
      </div>
    </div>
  );
}

// StageOnAxis is a stage's bar, where it lies in the whole time. The bar of an unknown
// stage is hollow: the stage lies somewhere in it.
function StageOnAxis({ stage: s, place, whole, live }: {
  stage: StageTime;
  place: Stretch | null;
  whole: number;
  live: boolean;
}) {
  if (!place) return null;
  const colour = s.milliseconds === null ? 'unknown' : systemOf(s.stage).toLowerCase();
  return (
    <span
      className={`stage-row__bar stage-part--${colour}${s.state === 'current' ? ' stage-part--current' : ''}`}
      style={{ marginLeft: percent(place.start, whole), width: percent(place.length, whole) }}
      title={stageText(s, live)}
    />
  );
}

// tickEdge keeps the label of a tick at either end of the axis within the card.
function tickEdge(at: number, whole: number): string {
  if (at === 0) return ' stages-axis__tick--start';
  return at > 0.9 * whole ? ' stages-axis__tick--end' : '';
}
