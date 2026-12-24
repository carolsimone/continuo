import { Fragment, useEffect, useRef, useState } from 'react';
import { useNavigate } from 'react-router';
import PageHeader from './PageHeader';
import { readJson } from './read-json';
import { formatDate } from './detail-page-helpers';
import { checkLabel, checkState, clockOffsetOff, clockOffsetText, isPaused, isStartUpCheck, isWatched, NODE_TELEMETRY, nodeTelemetryProblem, versionText } from './worker-helpers';
import type { WorkerCheckDTO, WorkerDTO, WorkersResponse } from './types';

// How often the page reads the workers again.
const POLL_MS = 10_000;

// connectionFacts is the first line of a worker's facts: since when it is
// connected and from where, or since when it is not.
function connectionFacts(w: WorkerDTO): string[] {
  if (w.connected) {
    return [`Connected since ${formatDate(w.connected_since)}`, ...(w.from_address ? [`from ${w.from_address}`] : [])];
  }
  if (w.disconnected_since) {
    return [`Disconnected since ${formatDate(w.disconnected_since)}`, ...(w.from_address ? [`last from ${w.from_address}`] : [])];
  }
  // The instance that held the connection stopped renewing the lease without
  // seeing the connection close: it crashed or froze.
  return ['No working connection', `lease last renewed ${formatDate(w.renewed_at)}`];
}

function Facts({ items }: { items: string[] }) {
  return (
    <div className="preview-facts schedule-facts">
      {items.map((item, i) => (
        <Fragment key={item}>
          {i > 0 && <span className="preview-facts__sep" aria-hidden="true">·</span>}
          <span>{item}</span>
        </Fragment>
      ))}
    </div>
  );
}

// STATE_PILL is the pill class of each state a check shows.
const STATE_PILL: Record<string, string> = {
  Passed: 'pill-sm--succeeded',
  Failed: 'pill-sm--failed',
  Running: 'pill-sm--running',
  'Not run yet': 'pill-sm--muted',
  Off: 'pill-sm--muted',
};

// CheckRow is one check of a worker: its name, its state, when it last ended
// and, when it failed or is off, why, cut to one line with a toggle to read it
// whole.
function CheckRow({ check: c }: { check: WorkerCheckDTO }) {
  const [open, setOpen] = useState(false);
  const watched = isWatched(c.check);
  const state = checkState(c, watched);
  let when = c.checked_at ? formatDate(c.checked_at) : 'never';
  if (watched) when = 'watched';
  return (
    <tr className="worker-check">
      <td>{checkLabel(c.check)}</td>
      <td><span className={`pill-sm ${STATE_PILL[state]}`}>{state}</span></td>
      <td className="nodes-ts">{when}</td>
      <td className="nodes-reason">
        {c.problem ? (
          <>
            <span className={open ? 'nodes-error-full nodes-error-full--visible' : 'nodes-error-short'} title={c.problem}>{c.problem}</span>
            {' '}
            <button type="button" className="btn btn--compact btn--secondary" onClick={() => setOpen(!open)}>{open ? 'less' : 'more'}</button>
          </>
        ) : <span className="nodes-dash">—</span>}
      </td>
    </tr>
  );
}

// RecheckButton asks the worker to run every check again: Asking… while the
// request goes, Asked for 3 s once execution-controller recorded it, and the
// error below the row when it did not.
function RecheckButton({ worker: w }: { worker: WorkerDTO }) {
  const [state, setState] = useState<'idle' | 'loading' | 'success'>('idle');
  const [error, setError] = useState<string | null>(null);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => { if (timer.current) clearTimeout(timer.current); }, []);
  const ask = async () => {
    setState('loading');
    setError(null);
    try {
      const r = await fetch(`/api/workers/${encodeURIComponent(w.tenant_id)}/${encodeURIComponent(w.worker_id)}/checks`, { method: 'POST' });
      if (!r.ok) {
        const body = await r.json().catch(() => ({}));
        throw new Error(body.error || `the request was refused (${r.status})`);
      }
      setState('success');
      timer.current = setTimeout(() => setState('idle'), 3000);
    } catch (e: any) {
      setState('idle');
      setError(e.message);
    }
  };
  const label = { idle: '↻ Run checks again', loading: 'Asking…', success: 'Asked' }[state];
  return (
    <>
      <div className="worker-card__actions">
        <button type="button" className={`btn btn--secondary${state === 'loading' ? ' is-loading' : ''}${state === 'success' ? ' is-success' : ''}`}
          disabled={state === 'loading'} onClick={ask}
          title={w.connected ? 'The worker runs every check again now; the results show here within a minute'
            : 'The worker runs every check again when it next connects'}>
          {label}
        </button>
      </div>
      {error && (
        <div className="info-strip info-strip--error">
          <span className="info-strip__icon" aria-hidden="true">⚠</span>Could not ask the worker to run its checks again: {error}
        </div>
      )}
    </>
  );
}

// readiness is the notice of a worker's checks: one that keeps it from work
// names the check and its problem, the pause says the Jobs already running
// finish, and a start-up check that failed after the worker was ready, or node
// telemetry the worker cannot take, says the worker still takes work.
function Readiness({ worker: w }: { worker: WorkerDTO }) {
  if (!w.ready) {
    const failed = (w.checks ?? []).find((c) => c.check === w.failed_check);
    const why = failed?.problem ? `: ${failed.problem}` : '';
    if (isPaused(w)) {
      return (
        <div className="info-strip info-strip--warning">
          <span className="info-strip__icon" aria-hidden="true">⚠</span>
          Takes no new work{why}. The Jobs already running finish; Runs sent to it fail worker_not_ready and are tried again.
        </div>
      );
    }
    return (
      <div className="info-strip info-strip--warning">
        <span className="info-strip__icon" aria-hidden="true">⚠</span>
        Takes no work: check {checkLabel(w.failed_check)} failed{why}. Runs sent to it fail worker_not_ready and are tried again.
      </div>
    );
  }
  const failed = (w.checks ?? []).filter((c) => !c.passed && !c.running && !c.off && isStartUpCheck(c.check));
  const telemetry = nodeTelemetryProblem(w.checks ?? []);
  return (
    <>
      {failed.length > 0 && (
        <div className="info-strip info-strip--warning">
          <span className="info-strip__icon" aria-hidden="true">⚠</span>
          {failed.map((c) => checkLabel(c.check)).join(', ')} failed when checked again. The worker still takes work; a Job that meets the same problem fails on its own.
        </div>
      )}
      {telemetry && (
        <div className="info-strip info-strip--warning">
          <span className="info-strip__icon" aria-hidden="true">⚠</span>
          Check {checkLabel(NODE_TELEMETRY)} failed: {telemetry}. The worker still takes work, and every Job runs as before.
        </div>
      )}
    </>
  );
}

function WorkerCard({ worker: w }: { worker: WorkerDTO }) {
  const offsetOff = clockOffsetOff(w.clock_offset_seconds);
  const details = [
    `version ${versionText(w.version)}`,
    `clock ${clockOffsetText(w.clock_offset_seconds)}`,
    ...(w.held_by_instance ? [`held by ${w.held_by_instance}`] : []),
  ];
  return (
    <div className={`detail-card worker-card${w.connected ? '' : ' worker-card--offline'}`}>
      <div className="worker-card__header">
        <span className="worker-card__name">{w.worker_id}</span>
        <span className="pill-sm pill-sm--muted" title="tenant">{w.tenant_id}</span>
        <span className={`pill-sm ${w.connected ? 'pill-sm--succeeded' : 'pill-sm--failed'}`}>
          {w.connected ? 'Connected' : 'Disconnected'}
        </span>
        {w.connected && (
          <span className={`pill-sm ${w.ready ? 'pill-sm--succeeded' : 'pill-sm--failed'}`} title="whether the worker takes work">
            {w.ready ? 'Ready' : isPaused(w) ? 'Paused' : 'Not ready'}
          </span>
        )}
      </div>
      <Facts items={connectionFacts(w)} />
      <Facts items={details} />
      {w.connected && <Readiness worker={w} />}
      {(w.checks ?? []).length > 0 && (
        <table className="nodes-table worker-checks">
          <thead>
            <tr><th>Check</th><th>Result</th><th>Last run</th><th>Problem</th></tr>
          </thead>
          <tbody>
            {w.checks.map((c) => <CheckRow key={c.check} check={c} />)}
          </tbody>
        </table>
      )}
      <RecheckButton worker={w} />
      {offsetOff && (
        <div className="info-strip info-strip--warning">
          <span className="info-strip__icon" aria-hidden="true">⚠</span>
          The worker's clock is {clockOffsetText(w.clock_offset_seconds)}: more than 10 s off. Set the clock of the worker's node right.
        </div>
      )}
      {w.takeovers > 0 && (
        <div className="info-strip info-strip--warning">
          <span className="info-strip__icon" aria-hidden="true">⚠</span>
          Taken over {w.takeovers} {w.takeovers === 1 ? 'time' : 'times'}: two processes held the worker's key.
        </div>
      )}
    </div>
  );
}

// WorkersPage lists each worker's connection as execution-controller records
// it: connected or since when not, from which address, its version, its clock
// offset and the instance holding its connection, whether it takes work, and
// the last result of each of its checks, with a button that asks it to run
// them again. It reads them again every 10 s.
export default function WorkersPage() {
  const navigate = useNavigate();
  const [workers, setWorkers] = useState<WorkerDTO[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const abort = new AbortController();
    const load = () =>
      readJson<WorkersResponse>('/api/workers', abort.signal)
        .then((data) => {
          setWorkers(data.workers || []);
          setLoaded(true);
          setError(null);
        })
        .catch((e) => { if (!abort.signal.aborted) setError(e.message); });
    load();
    const id = setInterval(load, POLL_MS);
    return () => { clearInterval(id); abort.abort(); };
  }, []);

  return (
    <div className="page">
      <PageHeader>
        <button type="button" className="detail-back-link" onClick={() => navigate('/')}>← Back</button>
        <div className="detail-page-title">Workers</div>
      </PageHeader>
      <main className="page-content page-content--readable">
        {error && (
          <div className="info-strip info-strip--error">
            <span className="info-strip__icon" aria-hidden="true">⚠</span>{error}
          </div>
        )}
        {loaded && workers.length === 0 && !error && (
          <div className="info-strip info-strip--neutral">
            <span className="info-strip__icon" aria-hidden="true">ⓘ</span>No worker has connected yet.
          </div>
        )}
        {workers.length > 0 && (
          <>
            <div className="section-header">
              <div className="section-header__main">
                <span className="section-header__title">Workers</span>
                <span className="section-header__count">{workers.length}</span>
              </div>
            </div>
            {workers.map((w) => <WorkerCard key={`${w.tenant_id}/${w.worker_id}`} worker={w} />)}
          </>
        )}
      </main>
    </div>
  );
}
