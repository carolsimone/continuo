import type { ReactNode } from 'react';
import { isLiveAttempt } from '../detail-page-helpers';
import { formatCount } from '../node-helpers';
import RowToggle from '../RowToggle';
import type { AttemptTelemetry, LiveTelemetry, Median, NodeMedians, StageTime, TaskAttempt } from '../types';
import { medianBeside, medianText, wholeMedianText } from './medians';
import QueryList from './QueryList';
import { runtimeOnAxis } from './runtime-on-axis';
import SystemsLegend from './SystemsLegend';
import {
  axisTicks, formatMemory, formatMemoryLimit, formatMilliseconds, formatQueryTime, gotToRuntime, partClass, partKindOf, percent,
  runtimeAndWarehouse, splitTime, stageLabel, stageName, stagesOnAxis, stageText, stageTimeText, tickEdge, wholeTimeText,
  type RuntimeName, type Stretch,
} from './stages';
import { useAttemptQueries } from './useAttemptQueries';
import type { OpenQueryLists } from './useOpenAttempts';

// StagesCard lists the stages of one attempt in the order they happened, each with
// its time and a bar where it lies in the whole time, and names the attempt's pod and
// the machine it ran on. The start and the work of the runtime have a hole where a query
// waited, and the warehouse time a mark for each query there, as runtimeOnAxis places them
// once the card has read the attempt's queries. Once an attempt that got to its runtime has ended, it also says
// what its main container used, and while its pod tells its live numbers, what it uses now
// and the query it waits for. When the task's first attempt has a continuo lease wait,
// the card of a later attempt says that only the first one has it. The line of the
// warehouse time counts the attempt's queries, and opens and closes the list of them
// beneath it, which open keeps. runtime names the runtime of its node. medians are what the
// node's last succeeded runs took and used: with them the card shows the median beside each
// number, and it marks no number as high or low. An attempt that was never dispatched has no
// card.
export default function StagesCard({ attempt, taskHasContinuoLeaseWait, runtime, open, medians: ofNode }: {
  attempt: TaskAttempt;
  taskHasContinuoLeaseWait: boolean;
  runtime: RuntimeName;
  open: OpenQueryLists;
  medians?: NodeMedians;
}) {
  const { telemetry } = attempt;
  const queries = useAttemptQueries(attempt, open);
  const split = splitTime([attempt]);
  if (!telemetry || !split) return null;
  const { stages, whole_milliseconds: whole, query_count: queryCount, live: liveNumbers } = telemetry;
  const live = isLiveAttempt(attempt);
  const places = stagesOnAxis(telemetry);
  const inRuntime = runtimeOnAxis(telemetry, queries.list);
  const isReading = !queries.list && !queries.failed;
  const continuoLeaseWaitUnknown = stages.some(s => s.stage === 'continuo_lease_wait' && s.milliseconds === null);
  const { step, ticks } = axisTicks(whole);
  const hasQueries = queryCount !== null && queryCount > 0;
  const queryOrder = open.queryLists.get(attempt.attempt);
  const lacksQueries = !isReading && inRuntime?.outsideWaits === 'no breakdown';
  const medians = ofNode && ofNode.runs > 0 ? ofNode : undefined;
  const stageMedian = (stage: string) =>
    medians && medianText(medians.stages.find(m => m.stage === stage)?.milliseconds, medians, formatMilliseconds);
  return (
    <div className={`stages-card${liveNumbers ? ' stages-card--live' : ''}${medians ? ' stages-card--medians' : ''}`}>
      <div className="stages-card__head">
        <span className="section-header__title">Stages</span>
        <span className="section-header__count">{stages.length}</span>
        <span className="stages-card__what">{`attempt ${attempt.attempt + 1} · ${wholeTimeText(split, live)}`}</span>
        {medians && <span className="stages-card__median">{wholeMedianText(medians)}</span>}
        <SystemsLegend split={split} runtime={runtime} lacksQueries={lacksQueries} />
      </div>
      {liveNumbers && <LiveLine numbers={liveNumbers} memoryLimit={telemetry.memory_limit_bytes} />}
      <div className="stages-grid">
        <div className="stages-axis" aria-hidden="true">
          <span>stage</span>
          <span className="stages-axis__time">time</span>
          {medians && <span className="stages-axis__median">median</span>}
          <div className="stages-axis__ticks">
            {ticks.map(({ at, label }) => (
              <span key={at} className={`axis-tick${tickEdge(at, whole)}`} style={{ left: percent(at, whole) }}>
                {label}
              </span>
            ))}
          </div>
        </div>
        <ol className="stages-list">
          {attempt.attempt > 0 && taskHasContinuoLeaseWait && (
            <li>
              <StageLine name={stageLabel('continuo_lease_wait')} time="—" median={medians && '—'} chevronSpace={hasQueries}>
                first attempt only
              </StageLine>
            </li>
          )}
          {stages.map((s, i) => {
            const opensQueries = hasQueries && s.stage === 'warehouse_time';
            // Until the queries are read, nobody knows where the stages of the runtime were.
            const ofRuntime = inRuntime?.stretches[s.stage];
            const place = places[i];
            const stretches = (ofRuntime && isReading ? [] : ofRuntime) ?? (place ? [place] : []);
            return (
              <li key={s.stage} aria-current={s.state === 'current' ? 'step' : undefined}>
                <StageLine
                  name={(
                    <>
                      {stageName(s, live, runtime)}
                      {opensQueries && (
                        <span className="stage-row__queries">
                          <Separator />{`${formatCount(queryCount)} ${queryCount === 1 ? 'query' : 'queries'}`}
                        </span>
                      )}
                    </>
                  )}
                  time={stageTimeText(s)}
                  median={stageMedian(s.stage)}
                  current={s.state === 'current'}
                  gridStep={percent(step, whole)}
                  chevronSpace={hasQueries}
                  toggle={opensQueries
                    ? {
                      label: `Queries of attempt ${attempt.attempt + 1}`,
                      isOpen: queryOrder !== undefined,
                      onToggle: () => {
                        if (!queryOrder) queries.retry();
                        open.toggleQueryList(attempt.attempt);
                      },
                    }
                    : undefined}
                >
                  {s.stage === 'continuo_lease_wait' && s.milliseconds === null
                    ? 'not recorded, so the whole time leaves it out'
                    : (
                      <StageOnAxis
                        stage={s}
                        stretches={stretches}
                        sharedName={ofRuntime && lacksQueries && s.stage !== 'warehouse_time' ? runtimeAndWarehouse(runtime) : undefined}
                        whole={whole}
                        text={stageText(s, live, runtime)}
                      />
                    )}
                </StageLine>
                {opensQueries && queryOrder && (
                  <QueryList
                    queries={queries}
                    goesOn={liveNumbers !== undefined}
                    order={queryOrder}
                    onOrder={order => open.orderQueryList(attempt.attempt, order)}
                    inRuntime={inRuntime}
                    runtime={runtime}
                  />
                )}
              </li>
            );
          })}
        </ol>
      </div>
      {split.unknown > 0 && (
        <p className="stages-card__note">
          {continuoLeaseWaitUnknown ? 'The other stages' : 'The stages'} marked unknown
          took {formatMilliseconds(split.unknown)} together{live && ' so far'}.
        </p>
      )}
      <div className="stages-card__where">
        pod <code>{telemetry.pod_name ?? '—'}</code>
        <Separator />machine <code>{telemetry.machine_name ?? '—'}</code>
        {!live && gotToRuntime(stages) && (
          <>
            <Separator />CPU time <b>{measured(telemetry.cpu_time_milliseconds, formatMilliseconds)}</b>
            {medians && medianBeside(medians.cpu_time_milliseconds, medians, formatMilliseconds)}
            <Separator />memory peak <b>{measured(telemetry.memory_peak_bytes, formatMemory)}</b>
            {ofLimit(telemetry.memory_peak_bytes, telemetry.memory_limit_bytes)}
            {medians && medianBeside(medians.memory_peak_bytes, medians, formatMemory)}
          </>
        )}
        {live && medians && (
          <>
            <MedianUse name="CPU time" median={medians.cpu_time_milliseconds} medians={medians} format={formatMilliseconds} />
            <MedianUse name="memory peak" median={medians.memory_peak_bytes} medians={medians} format={formatMemory} />
          </>
        )}
      </div>
    </div>
  );
}

// MedianUse says the median of what the attempts of a node use, under a card whose attempt goes
// on: what that one uses stands in the line of its live numbers, which has no room for more.
function MedianUse({ name, median, medians, format }: {
  name: string;
  median: Median | null;
  medians: NodeMedians;
  format: (n: number) => string;
}) {
  return median && <><Separator />median {name} {medianText(median, medians, format)}</>;
}

// LiveLine says what the main container of an attempt that runs uses, as its pod told last, when
// that was, and the query that has waited longest for its answer. The memory peak names the memory
// limit (memoryLimit) beside it. Each stands in a place of its own, and the place of the query
// stays while no query waits, so that nothing moves when a number gets longer or a query comes
// and goes.
function LiveLine({ numbers, memoryLimit }: { numbers: LiveTelemetry; memoryLimit: AttemptTelemetry['memory_limit_bytes'] }) {
  const { at, memory_bytes, memory_peak_bytes, cpu_time_milliseconds, waiting } = numbers;
  return (
    <div className="stages-card__live">
      <span>memory now <b>{measured(memory_bytes, formatMemory)}</b></span>
      <span className="stages-card__peak">
        memory peak so far <b>{measured(memory_peak_bytes, formatMemory)}</b>{ofLimit(memory_peak_bytes, memoryLimit)}
      </span>
      <span>CPU so far <b>{measured(cpu_time_milliseconds, formatMilliseconds)}</b></span>
      {at && <span>read at <time dateTime={at}>{new Date(at).toLocaleTimeString()}</time></span>}
      <span className="stages-card__waiting">
        {waiting && <>{`query ${waiting.position} (${waiting.kind}) running `}<b>{formatQueryTime(waiting.milliseconds)}</b></>}
      </span>
    </div>
  );
}

// measured writes a number, and says so when nobody measured it.
function measured(n: number | null, format: (n: number) => string): string {
  return n === null ? 'not measured' : format(n);
}

// ofLimit is what stands after the memory peak of an attempt: the memory limit of its main
// container. It is nothing when nobody told the limit, or measured the peak to compare with it.
function ofLimit(peak: number | null, limit: AttemptTelemetry['memory_limit_bytes']): string {
  return peak === null || limit === null || limit === undefined ? '' : ` of ${formatMemoryLimit(limit)}`;
}

// StageLine is one line of the card: a stage's name, its time, the median of the node's runs
// when the card has medians, and on a track with a grid line at every gridStep of the whole
// time what the card shows of it (children). toggle
// makes it the line that opens; the other lines of its card keep the space of the chevron
// (chevronSpace), so that all names start at the same x.
function StageLine({ name, time, median, current = false, gridStep, chevronSpace, toggle, children }: {
  name: ReactNode;
  time: string;
  median?: string;
  current?: boolean;
  gridStep?: string;
  chevronSpace: boolean;
  toggle?: { label: string; isOpen: boolean; onToggle: () => void };
  children: ReactNode;
}) {
  return (
    <div
      className={`stage-row${current ? ' stage-row--current' : ''}${toggle ? ' stage-row--opens' : ''}`}
      onClick={toggle?.onToggle}
    >
      <div className="stage-row__name">
        {chevronSpace
          ? (
            <RowToggle label={toggle?.label ?? ''} isOpen={toggle?.isOpen ?? false} onToggle={toggle?.onToggle}>
              {name}
            </RowToggle>
          )
          : name}
      </div>
      <span className="stage-row__time">{time}</span>
      {median && <span className="stage-row__median"><span className="stage-row__median-word">median </span>{median}</span>}
      <span className="stage-row__track" style={gridStep ? { backgroundSize: `${gridStep} 100%` } : undefined}>
        {children}
      </span>
    </div>
  );
}

function Separator() {
  return <span className="stages-card__sep"> · </span>;
}

// StageOnAxis draws a stage where it lies in the whole time, one bar for each of stretches. The
// bar of an unknown stage is hollow: the stage lies somewhere in it. The last bar of the stage
// the attempt is in goes on. sharedName names time that is not the stage's alone, as queries
// that are not listed may have waited in it.
function StageOnAxis({ stage: { stage, state, milliseconds }, stretches, sharedName, whole, text }: {
  stage: StageTime;
  stretches: Stretch[];
  sharedName?: string;
  whole: number;
  text: string;
}) {
  const colour = partClass(milliseconds === null ? 'unknown' : sharedName ? 'no breakdown' : partKindOf(stage));
  return stretches.map(({ start, length }, i) => {
    const isCurrent = state === 'current' && i === stretches.length - 1;
    return (
      <span
        key={start}
        className={`stage-row__bar${stretches.length > 1 ? ' stage-row__bar--one-of-many' : ''} ${colour}${isCurrent ? ' stage-part--current' : ''}`}
        style={{ left: percent(start, whole), width: percent(length, whole) }}
        title={sharedName ? `${sharedName} ${formatQueryTime(length)}` : text}
      />
    );
  });
}
