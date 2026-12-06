import { Fragment, useEffect, useState } from 'react';
import { useNavigate } from 'react-router';
import PageHeader from './PageHeader';
import { readJson } from './read-json';
import { formatDate } from './detail-page-helpers';
import { clockOffsetOff, clockOffsetText, versionText } from './worker-helpers';
import type { WorkerDTO, WorkersResponse } from './types';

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
      </div>
      <Facts items={connectionFacts(w)} />
      <Facts items={details} />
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
// offset and the instance holding its connection. It reads them again every
// 10 s.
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
