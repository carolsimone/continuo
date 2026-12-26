import { useEffect, useRef } from 'react';
import { attemptPillClass, formatDate } from '../detail-page-helpers';
import type { LiveTelemetry } from '../types';
import { useAttemptOutput } from './useAttemptOutput';
import type { ContainerOutput } from './live-output';

function endPill(c: ContainerOutput) {
  if (!c.ended) return <span className="pill-sm pill-sm--running">running</span>;
  const ok = c.ended.exitCode === 0;
  return (
    <span className={`pill-sm ${ok ? 'pill-sm--succeeded' : 'pill-sm--failed'}`}>
      exit {c.ended.exitCode}
      {c.ended.reason && !ok ? ` · ${c.ended.reason}` : ''}
    </span>
  );
}

// ContainerBlock is one container's output: its name, when it started and
// how it ended, then its text, which keeps the newest line in view while the
// reader has not scrolled up.
function ContainerBlock({ c, version }: { c: ContainerOutput; version: number }) {
  const ref = useRef<HTMLPreElement>(null);
  const atBottom = useRef(true);
  useEffect(() => {
    const el = ref.current;
    if (el && atBottom.current) el.scrollTop = el.scrollHeight;
  }, [version]);
  return (
    <div className="live-output__container">
      <div className="live-output__container-head">
        <code>{c.name}</code>
        {c.startedAt && <span className="nodes-ts">started {formatDate(c.startedAt)}</span>}
        {endPill(c)}
      </div>
      <pre
        ref={ref}
        className="log-block live-output__text"
        onScroll={(e) => {
          const el = e.currentTarget;
          atBottom.current = el.scrollHeight - el.scrollTop - el.clientHeight < 24;
        }}
      >
        {c.cut && <span className="live-output__cut">… earlier output cut …{'\n'}</span>}
        {c.text}
      </pre>
    </div>
  );
}

// AttemptNumbers is what the pod of an attempt told last, with the attempt it is of.
export interface AttemptNumbers {
  taskId: string;
  attempt: number;
  numbers: LiveTelemetry;
}

// LiveOutputPanel shows a running attempt's output as its containers print
// it, with the attempt's progress: when the worker accepted it, each
// container's start and end, whether the worker's connection is down, and
// how the attempt ended. It gives the attempt's live numbers, which come with
// the output, to onNumbers.
export default function LiveOutputPanel({ taskId, attempt, onNumbers }: {
  taskId: string;
  attempt: number;
  onNumbers?: (numbers: AttemptNumbers) => void;
}) {
  const { output, state, version } = useAttemptOutput(taskId, attempt);
  const conn = output.connection;
  const { numbers } = output;
  useEffect(() => {
    if (numbers) onNumbers?.({ taskId, attempt, numbers });
  }, [taskId, attempt, numbers, onNumbers]);
  return (
    <div className="live-output" aria-label="Live output">
      <div className="live-output__head">
        <span className="section-header__title">Live output</span>
        {output.accepted && <span className="nodes-ts">accepted {formatDate(output.accepted)}</span>}
        {output.ended && (
          <span className={`pill-sm ${attemptPillClass(output.ended)}`}>{output.ended}</span>
        )}
      </div>
      {conn && !conn.up && !output.ended && (
        <div className="info-strip info-strip--warning">
          <span className="info-strip__icon">⚠</span>
          {conn.downSince
            ? `Connection to worker ${conn.workerId} down since ${formatDate(conn.downSince)}`
            : `Connection to worker ${conn.workerId} down`}
        </div>
      )}
      {state === 'failed' && <div className="info-strip info-strip--error">This attempt&apos;s live output cannot be shown.</div>}
      {output.containers.length === 0 && state !== 'failed' && (
        <div className="info-strip info-strip--neutral">
          {state === 'ended' ? 'The attempt printed nothing.' : 'Waiting for the attempt to start…'}
        </div>
      )}
      {output.containers.map((c) => (
        <ContainerBlock key={c.name} c={c} version={version} />
      ))}
    </div>
  );
}
