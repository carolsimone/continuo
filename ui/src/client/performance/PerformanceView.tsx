import type { SchedulePerformance } from '../types';
import NodeTimesTable from './NodeTimesTable';
import ScheduleRunChart from './ScheduleRunChart';
import { RUN_CHOICES } from './useSchedulePerformance';

// PerformanceView is the Performance tab of a schedule's page: where its time went the last
// times it got to its end, one bar for each time, and the median time of each of its nodes over
// them. On the page, such a time is a complete run. performance is null until it is read.
export default function PerformanceView({ schedule, performance, performanceOf, runs, setRuns, readFailed }: {
  schedule: string;
  performance: SchedulePerformance | null;
  // How many of the last runs performance was asked for.
  performanceOf: number | null;
  // How many of the last runs are asked for. The schedule can have fewer.
  runs: number;
  setRuns: (runs: number) => void;
  readFailed: boolean;
}) {
  return (
    <div className="performance-view">
      <div className="form-field">
        <label htmlFor="performance-runs">Show</label>
        <select id="performance-runs" value={runs} onChange={e => setRuns(Number(e.target.value))}>
          {RUN_CHOICES.map(choice => <option key={choice} value={choice}>last {choice} runs</option>)}
        </select>
        <span role="status">
          {performance !== null && performance.runs.length > 0 && performanceOf !== runs && (
            <span className="performance-view__behind">Still shown: last {performanceOf} runs.</span>
          )}
        </span>
      </div>
      {performance === null ? (
        <EmptyState
          title={readFailed ? 'Performance unavailable' : 'Loading performance…'}
          copy={readFailed ? 'This page updates once the server answers.' : 'Fetching the times of the last runs…'}
        />
      ) : performance.runs.length === 0 ? (
        <EmptyState
          title="No complete run yet."
          copy="A run is complete once every node of the schedule has succeeded, in the run or in a rerun of it. Runs that only test or build are left out."
        />
      ) : (
        <Times schedule={schedule} performance={performance} />
      )}
    </div>
  );
}

function Times({ schedule, performance: { runs, nodes } }: { schedule: string; performance: SchedulePerformance }) {
  return (
    <>
      <section className="detail-card">
        <div className="section-header">
          <div className="section-header__main">
            <span className="section-header__title">Node time per run</span>
            <span className="section-header__count">{runs.length}</span>
          </div>
          <div className="section-header__sub">
            A bar is the node time by system of one complete run of the schedule, and the dark line is how long it took. A failed
            run is one bar with the reruns and rebases that finished it, and has no bar until they do. Runs that only test or
            build are left out.
          </div>
        </div>
        <ScheduleRunChart runs={runs} />
        <p className="performance-view__note">
          Node time adds up the time of every node. Nodes run in parallel, so it can be longer than the run.
        </p>
      </section>
      {nodes.length > 0 && (
        <section className="detail-card">
          <div className="section-header">
            <div className="section-header__main">
              <span className="section-header__title">Nodes by median time</span>
              <span className="section-header__count">{nodes.length}</span>
            </div>
            <div className="section-header__sub">
              The medians of a node are of the bars above in which an attempt of it succeeded, each with the latest such attempt.
            </div>
          </div>
          <NodeTimesTable schedule={schedule} nodes={nodes} runs={runs.length} />
        </section>
      )}
    </>
  );
}

function EmptyState({ title, copy }: { title: string; copy: string }) {
  return (
    <div className="graph-empty-state">
      <p className="graph-empty-title">{title}</p>
      <p className="graph-empty-copy">{copy}</p>
    </div>
  );
}
