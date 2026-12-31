import { Fragment, useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { Link, useLocation, useNavigate, useParams, useSearchParams } from 'react-router';
import PageHeader from './PageHeader';
import Tabs, { useActiveTab } from './Tabs';
import NodeDataContractPanel from './NodeDataContractPanel';
import { useNodeHistory } from './useNodeHistory';
import { useSingleNodeRun } from './useSingleNodeRun';
import type { NodeMedians, NodeRun, NodeDetailFrom, NodesResponse } from './types';
import { kindLabel, computeNodeStats, dormantTitle, formatRelative, formatTimeout, tagOfImage } from './node-helpers';
import { isLiveAttempt, isTerminalStatus, latestAttempt, runPagePath, taskPillClass, taskStatusTitle } from './detail-page-helpers';
import type { LiveNews } from './live-output/live-output';
import LiveOutputPanel from './live-output/LiveOutputPanel';
import { attemptLogHref } from './attempt-log';
import AttemptsRow from './attempt-stages/AttemptsRow';
import { memoryNote } from './attempt-stages/memory-note';
import { p95WholeTime, wholeMedianText } from './attempt-stages/medians';
import StagesCard from './attempt-stages/StagesCard';
import { SystemCells, SystemHeads } from './attempt-stages/SystemColumns';
import RunChart from './attempt-stages/RunChart';
import SystemsLegend from './attempt-stages/SystemsLegend';
import { TaskTime } from './attempt-stages/TimeCell';
import { formatMilliseconds, hasContinuoLeaseWait, longestOf, runtimeName, sharedRuntimeName, splitTime } from './attempt-stages/stages';
import { useLiveQueryList, useOpenAttempts, type OpenAttempts, type OpenQueryLists } from './attempt-stages/useOpenAttempts';
import ErrorCell from './ErrorCell';
import LogLink from './LogLink';
import NodeTypeIcon from './NodeTypeIcon';
import RowToggle from './RowToggle';
import RunSourcePickerDialog from './RunSourcePickerDialog';
import FullRefreshConfirmDialog from './FullRefreshConfirmDialog';
import { type NodeType, type RunStatus, NODE_TYPES_SUPPORTING_FULL_REFRESH } from '../server/generated/vocabulary.gen';
import { isNodeOperation, type NodeOperation } from '../server/shared/operation';

const PYTHON_CSV: NodeType = 'python-csv';
const DBT_SEED: NodeType = 'dbt-seed';

// Node types a full refresh can rebuild, as the contract declares them.
const FULL_REFRESH_NODE_TYPES: ReadonlySet<string> = new Set<string>(NODE_TYPES_SUPPORTING_FULL_REFRESH);

interface NodeMetaResponse {
  node_type?: string;
  test_count?: number;
  test_count_known?: boolean;
  // The CSV file a python-csv node loads; absent on every other node type.
  source_uri?: string;
  // True when the node is no longer active in the latest topology.
  inactive?: boolean;
}

function formatTime(iso: string | null): string {
  if (!iso) return '—';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

const HISTORY_COLUMNS = 11;

// ImageTag shows the tag of an image alone, with the whole reference as its title. An image
// that is a tag alone, as a dbt node's is, or that has no tag, shows as it is.
function ImageTag({ image }: { image: string }) {
  const tag = tagOfImage(image);
  return <code title={tag === image ? undefined : image}>{tag || '—'}</code>;
}

// NodeRunRow is one task of the node's history: how it ended and where the time of all
// its attempts went, on the scale of longest, the time of the longest task of the
// history. The date links to the task's run, above the run's schedule, as one history mixes
// the runs of several. The rest of the row opens and closes the table of every attempt
// beneath it, which openAttempts keeps, and medians are the node's. project is the node's.
function NodeRunRow({ run: r, project, longest, medians, openAttempts }: {
  run: NodeRun;
  project: string;
  longest: number;
  medians: NodeMedians | undefined;
  openAttempts: OpenAttempts;
}) {
  const attempts = r.attempts ?? [];
  const runtime = runtimeName(r.node_type);
  const newest = latestAttempt(attempts);
  const toggle = newest && (() => openAttempts.toggleTask(r.task_id, newest.attempt));
  const isOpen = openAttempts.taskOf(r.task_id) !== undefined;
  const note = memoryNote(attempts, project);
  const rowClass = [
    isOpen ? 'remediation-group--open' : '',
    isOpen || note !== '' ? 'nodes-row--no-border' : '',
    newest ? '' : 'nodes-row--static',
  ].filter(Boolean).join(' ');
  const created = formatTime(r.created_at);
  const logHref = attemptLogHref(r, r.task_status === 'succeeded' || r.task_status === 'failed' || r.task_status === 'cancelled');

  return (
    <Fragment>
      <tr
        className={rowClass}
        onClick={toggle}
      >
        <td>
          <RowToggle label={`Attempts in the run created ${created}`} isOpen={isOpen} onToggle={toggle}>
            <Link className="nodes-run-date" to={runPagePath(r.run_id)} onClick={e => e.stopPropagation()}>{created}</Link>
            <div className="nodes-node-schema">{r.schedule_name}</div>
            {r.plan_reason && <div className="task-reason">{r.plan_reason}</div>}
          </RowToggle>
        </td>
        <td>{kindLabel(r.kind)}</td>
        <td>
          <span className={`pill-sm ${taskPillClass(r.task_status)}`} title={taskStatusTitle(r.task_status)}>{r.task_status || '—'}</span>
          {(r.failure_class || r.failure_reason) && (
            <div className="nodes-reason">{[r.failure_class, r.failure_reason].filter(Boolean).join(' · ')}</div>
          )}
          {r.operation === 'full_refresh' && <span className="pill-sm pill-sm--muted">Full refresh</span>}
          {r.error_message && <ErrorCell message={r.error_message} />}
        </td>
        <td>{r.attempt + 1}</td>
        <td><TaskTime attempts={attempts} longest={longest} runtime={runtime} /></td>
        <SystemCells attempts={attempts} />
        <td><ImageTag image={r.image_tag} /></td>
        <td><LogLink href={logHref} label="logs" /></td>
      </tr>
      <AttemptsRow
        taskId={r.task_id}
        attempts={attempts}
        runtime={runtime}
        openAttempts={openAttempts}
        columns={HISTORY_COLUMNS}
        liveOutput={false}
        medians={medians}
        note={note}
      />
    </Fragment>
  );
}

// watchedRun is the task whose attempt the page watches: the newest one with an attempt that
// runs, as a newer task can wait for its turn to write the node, or else the newest one when
// it has not ended.
function watchedRun(runs: NodeRun[]): NodeRun | undefined {
  const [newest] = runs;
  return runs.find(({ attempts }) => {
    const attempt = latestAttempt(attempts);
    return attempt && isLiveAttempt(attempt);
  }) ?? (newest && !isTerminalStatus(newest.task_status as RunStatus) ? newest : undefined);
}

// WatchedAttempt shows an attempt while it runs: where its time went so far and what it uses
// now, beside the medians of its node, above its live output. run is its task, and onNews
// gets what its live output tells.
function WatchedAttempt({ run: { task_id, attempt, attempts = [], node_type }, medians, openQueryList, onNews }: {
  run: NodeRun;
  medians: NodeMedians | undefined;
  openQueryList: (taskId: string, attempt: number) => OpenQueryLists;
  onNews: (news: LiveNews) => void;
}) {
  const running = attempts.find(a => a.attempt === attempt && isLiveAttempt(a));
  return (
    <div className="live-attempt">
      {running && (
        <StagesCard
          attempt={running}
          taskHasContinuoLeaseWait={hasContinuoLeaseWait(attempts)}
          runtime={runtimeName(node_type)}
          open={openQueryList(task_id, attempt)}
          medians={medians}
        />
      )}
      <LiveOutputPanel key={`${task_id}/${attempt}`} taskId={task_id} attempt={attempt} onNews={onNews} />
    </div>
  );
}

// The page's tabs, as the `tab` query parameter names them; History is the
// default and writes nothing to the URL.
const TAB_SLUGS = ['history', 'data-contract'];

export default function NodeDetailPage() {
  const { fqn } = useParams<{ fqn: string }>();
  const navigate = useNavigate();
  const location = useLocation();
  const from = (location.state as { from?: NodeDetailFrom } | null)?.from;
  const [searchParams, setSearchParams] = useSearchParams();

  let backLabel = '← Back to Nodes';
  let backPath = '/?tab=nodes';
  if (from?.type === 'schedule') {
    backLabel = `← Back to ${from.name}`;
    backPath = (from.mode === 'latest' ? `/schedule/${from.name}/latest` : `/schedule/${from.name}`) + (from.search ?? '');
  }
  const openAttempts = useOpenAttempts();
  const openLiveQueryList = useLiveQueryList();
  const [pickerOpen, setPickerOpen] = useState(false);
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [pendingSource, setPendingSource] = useState<string | null>(null);
  const [testCount, setTestCount] = useState<{ count: number; known: boolean } | null>(null);
  const [nodeType, setNodeType] = useState('');
  const [sourceUri, setSourceUri] = useState('');
  const [inactive, setInactive] = useState(false);
  // The task timeout the node's tasks get and whether the live release
  // declares it (else it is the install default); null while unknown or when
  // the node has no node-list row.
  const [taskTimeout, setTaskTimeout] = useState<{ seconds: number; declared: boolean } | null>(null);
  // Whether the node is dormant in the live release (it belongs to no
  // schedule), and when it last ran; null while unknown or when the node has no
  // node-list row.
  const [dormant, setDormant] = useState<{ lastRunAt: string | null } | null>(null);
  const activeTab = useActiveTab('tab', 'history', TAB_SLUGS);

  const canFullRefresh = FULL_REFRESH_NODE_TYPES.has(nodeType);

  // The operation is the one the `operation` query parameter names, so a reload
  // or a copied link opens the page with it. Run is the default and writes
  // nothing to the URL. A full refresh counts as Run once the node's type is
  // known and does not support it.
  const namedOperation = searchParams.get('operation');
  const operation: NodeOperation = !isNodeOperation(namedOperation)
    || (namedOperation === 'full_refresh' && nodeType !== '' && !canFullRefresh)
    ? 'run' : namedOperation;
  const setOperation = (picked: NodeOperation) => {
    const next = new URLSearchParams(searchParams);
    if (picked === 'run') next.delete('operation');
    else next.set('operation', picked);
    // The page stays the same page, so what it was opened with stays with it.
    setSearchParams(next, { replace: true, state: location.state });
  };

  const parts = (fqn ?? '').split('.');
  const project = parts[0] ?? '';
  const schema  = parts[1] ?? '';
  const table   = parts.slice(2).join('.');

  const { runs, runsKnown, outage, medians, readAgain, onNews } = useNodeHistory({ project, schema, table }, operation);

  useEffect(() => {
    setTestCount(null);
    setNodeType('');
    setSourceUri('');
    setInactive(false);
    if (!project || !schema || !table) return;
    let current = true;
    fetch(`/api/nodes/${encodeURIComponent(project)}/${encodeURIComponent(schema)}/${encodeURIComponent(table)}/meta`)
      .then(r => (r.ok ? r.json() : null))
      .then((m: NodeMetaResponse | null) => {
        if (!current) return;
        setTestCount(m && typeof m.test_count === 'number'
          ? { count: m.test_count, known: Boolean(m.test_count_known) }
          : null);
        setNodeType(m?.node_type ?? '');
        setSourceUri(m?.source_uri ?? '');
        setInactive(Boolean(m?.inactive));
      })
      .catch(() => {
        if (!current) return;
        setTestCount(null);
        setNodeType('');
        setSourceUri('');
        setInactive(false);
      });
    return () => { current = false; };
  }, [project, schema, table]);

  // The node's row of the node list: its task timeout and whether it is
  // dormant, with its last run. The search filters on the table name only (an
  // exact match within the project), so rows of other schemas sharing the table
  // name can come back: the schema is matched client-side.
  //
  // Each read takes the next number, and an answer replaces what the page holds
  // only when its number is above that of every answer already applied, so an
  // older read never lands over a newer one. A read that fails applies nothing
  // and does not hold back an older read still in flight. A change of node
  // counts every read started so far as applied: the answers still in flight
  // for the node left land nowhere.
  const summaryStartedRef = useRef(0);
  const summaryAppliedRef = useRef(0);
  const fetchNodeSummary = useCallback(() => {
    if (!project || !schema || !table) return;
    const myRead = ++summaryStartedRef.current;
    fetch(`/api/nodes?project=${encodeURIComponent(project)}&search=${encodeURIComponent(table)}&operation=run`)
      .then(r => {
        if (!r.ok) throw new Error(`node list answered ${r.status}`);
        return r.json();
      })
      .then((data: NodesResponse) => {
        const row = data.nodes.find(n => n.schema_name === schema);
        if (myRead <= summaryAppliedRef.current) return;
        summaryAppliedRef.current = myRead;
        setTaskTimeout(row && typeof row.timeout_seconds === 'number' && row.timeout_seconds > 0
          ? { seconds: row.timeout_seconds, declared: !!row.timeout_declared }
          : null);
        setDormant(row?.dormant ? { lastRunAt: row.last_run_at ?? null } : null);
      })
      .catch(() => { /* the page keeps what it holds */ });
  }, [project, schema, table]);

  // A new node starts with nothing known about it.
  useEffect(() => {
    setTaskTimeout(null);
    setDormant(null);
    fetchNodeSummary();
    return () => { summaryAppliedRef.current = summaryStartedRef.current; };
  }, [fetchNodeSummary]);

  // A dialog opened for the node left is closed in the commit that shows the new
  // node: a full refresh it confirms would otherwise run on the node the page
  // shows now and drop its table.
  useLayoutEffect(() => {
    setPickerOpen(false);
    setConfirmOpen(false);
    setPendingSource(null);
  }, [project, schema, table]);

  // latestHasNoTests reflects the LATEST topology's test_count only. It gates the
  // latest-mode button (which the backend evaluates against latest metadata) but
  // NOT the older-release path: a release_of_run test is validated against the
  // source run's own pinned test_count, which this page does not know, so testing
  // an older version stays available and the backend's no_tests check is the
  // backstop there. Only a KNOWN, positive test_count is runnable: a known zero
  // and an unset count (a node predating test_count capture, so test_count_known
  // is false) are both treated as "no tests" and gate the latest-mode button,
  // matching run-controller's single-node gate.
  const latestHasNoTests = testCount !== null && !(testCount.known && testCount.count > 0);

  // The newest run in the history that a press of this page could have made:
  // a single-node run. Any other run of the node (a cron or manual run, a
  // rerun) is not the outcome of a press, so it does not end the wait for one. While the history is not
  // known (a read in flight or failed) the page observes nothing; a history
  // with no single-node run in its window observes none.
  const newestNodeRunId = runsKnown ? (runs.find(r => r.kind === 'single_node_run')?.run_id ?? null) : undefined;

  // A started run reads the history again, and the node's row of the node list,
  // whose last run a run or a full refresh moves.
  const handleStarted = useCallback(() => {
    readAgain();
    fetchNodeSummary();
  }, [readAgain, fetchNodeSummary]);

  // A press is one action while the history shows no single-node run newer than the
  // one the press saw.
  const { runState, runError, postRun } = useSingleNodeRun(
    { project, schema, table },
    { operation, observed: newestNodeRunId, onStarted: handleStarted },
  );

  // A full refresh drops the node's table, so it is only posted once confirmed.
  const handleRunLatest = useCallback(() => {
    if (operation === 'full_refresh') { setPendingSource(null); setConfirmOpen(true); return; }
    postRun({});
  }, [postRun, operation]);
  const handlePickSource = useCallback((runId: string) => {
    setPickerOpen(false);
    if (operation === 'full_refresh') { setPendingSource(runId); setConfirmOpen(true); return; }
    postRun({ source_run_id: runId });
  }, [postRun, operation]);
  const handleConfirmFullRefresh = useCallback((acknowledged: string[]) => {
    setConfirmOpen(false);
    postRun({
      ...(pendingSource ? { source_run_id: pendingSource } : {}),
      ...(acknowledged.length > 0 ? { acknowledged_dependents: acknowledged } : {}),
    }, 'full_refresh');
  }, [postRun, pendingSource]);

  const pendingRun = pendingSource ? runs.find(r => r.run_id === pendingSource) : undefined;
  const sourceLine = pendingRun
    ? `Rebuilds from the release of the run on ${formatTime(pendingRun.created_at)} (image ${pendingRun.image_tag}).`
    : undefined;

  const stats = computeNodeStats(runs);
  const watched = watchedRun(runs);
  const attemptsOfRuns = runs.map(r => r.attempts ?? []);
  const longest = longestOf(attemptsOfRuns);
  const p95 = p95WholeTime(attemptsOfRuns);
  const time = splitTime(attemptsOfRuns.flat());
  const runtime = sharedRuntimeName(runs.map(r => runtimeName(r.node_type)));

  const runLatestClass = ['btn', 'btn--secondary', runState === 'loading' ? 'is-loading' : '', runState === 'success' ? 'is-success' : ''].filter(Boolean).join(' ');

  const runVerb =
    operation === 'test' ? 'Test this node'
    : operation === 'build' ? 'Build this node'
    : operation === 'full_refresh' ? 'Full refresh this node'
    : 'Run this node';

  // A node no longer active in the latest topology has no latest version to
  // run, so every latest-mode operation is unavailable for it; only the
  // older-release button remains.
  const latestUnavailable = inactive;

  // The latest-mode test button is also gated by latest test metadata; the
  // older-release button is never blocked here (see latestHasNoTests). For a
  // retired node the inactive strip already explains why latest is unavailable.
  const latestTestBlocked = operation === 'test' && latestHasNoTests && !inactive;

  // Until the node's type is known a full refresh cannot be validated, so both
  // buttons stay disabled while it is selected.
  const fullRefreshUnavailable = operation === 'full_refresh' && !canFullRefresh;

  return (
    <div className="page">
      {pickerOpen && createPortal(
        <RunSourcePickerDialog
          runs={runs}
          operation={operation}
          onPick={handlePickSource}
          onClose={() => setPickerOpen(false)}
        />,
        document.body,
      )}

      {confirmOpen && createPortal(
        <FullRefreshConfirmDialog
          fqn={fqn ?? ''}
          project={project}
          schema={schema}
          table={table}
          sourceRunId={pendingSource}
          source={sourceLine}
          seed={nodeType === DBT_SEED}
          objects={runs[0]?.blocking_objects}
          onConfirm={handleConfirmFullRefresh}
          onClose={() => setConfirmOpen(false)}
        />,
        document.body,
      )}

      <PageHeader>
        <button className="detail-back-link" onClick={() => navigate(backPath)}>
          {backLabel}
        </button>
        <div className="detail-title-block">
          <div className="detail-scheduler-name detail-node-title">
            <NodeTypeIcon nodeType={nodeType} size={15} />
            {fqn}
            {nodeType && (
              <span className="info-strip info-strip--neutral info-strip--inline">{nodeType}</span>
            )}
            {dormant !== null && (
              <span className="info-strip info-strip--neutral info-strip--inline" title={dormantTitle(dormant.lastRunAt)}>
                dormant
              </span>
            )}
            {taskTimeout !== null && (
              <span className="info-strip info-strip--neutral info-strip--inline">
                {`task timeout ${formatTimeout(taskTimeout.seconds)} · ${taskTimeout.declared ? 'declared' : 'install default'}`}
              </span>
            )}
          </div>
          {nodeType === PYTHON_CSV && sourceUri && (
            <div className="detail-node-source">source: {sourceUri}</div>
          )}
        </div>
      </PageHeader>

      <Tabs
        variant="page"
        param="tab"
        defaultSlug="history"
        tabs={[
          { slug: 'history', label: 'History', count: stats.total },
          { slug: 'data-contract', label: 'Data contract' },
        ]}
      />

      <div className="page-action-row">
        <div className="form-field">
          <label htmlFor="node-operation">Operation</label>
          <select
            id="node-operation"
            value={operation}
            disabled={runState === 'loading'}
            onChange={e => setOperation(e.target.value as NodeOperation)}
          >
            <option value="run">Run</option>
            <option value="test">Test</option>
            <option value="build">Build</option>
            {canFullRefresh && <option value="full_refresh">Full refresh</option>}
          </select>
        </div>
        <button
          type="button"
          className={runLatestClass}
          disabled={runState === 'loading' || runState === 'success' || latestTestBlocked || fullRefreshUnavailable || latestUnavailable}
          onClick={handleRunLatest}
          title={latestTestBlocked
            ? 'The latest version of this node has no tests'
            : latestUnavailable
              ? 'This node is no longer active in the topology'
              : 'Run only this node against the latest topology'}
        >
          {runState === 'loading' ? 'Starting…' : runState === 'success' ? 'Started' : runVerb}
        </button>
        <button
          type="button"
          className="btn btn--secondary"
          disabled={runState === 'loading' || fullRefreshUnavailable}
          onClick={() => setPickerOpen(true)}
          title="Run this node with the image_tag from a past run"
        >
          Run on an older release…
        </button>
      </div>

      {latestTestBlocked && (
        <div className="info-strip info-strip--info">
          The latest version of this node has no tests. Run on an older release to test a version that did, or choose another operation.
        </div>
      )}

      {latestUnavailable && (
        <div className="info-strip info-strip--info">
          <span className="info-strip__icon">ℹ</span>
          This node is no longer active in the topology, so it cannot run from its latest version.
          Use “Run on an older release…” to run a version it had.
        </div>
      )}

      {operation === 'build' && (
        <div className="info-strip info-strip--info">
          <span className="info-strip__icon">ℹ</span>
          Build runs <code>dbt build</code> — it materializes each model and runs its
          attached tests together in a single execution (one pod), in dependency
          order.{activeTab === 'history' && ' These stats combine model + tests, not either on its own.'}
        </div>
      )}

      {operation === 'full_refresh' && (
        <div className="info-strip info-strip--info">
          <span className="info-strip__icon">ℹ</span>
          Full refresh drops this node&apos;s table and builds it again from scratch; a seed&apos;s
          full refresh also rebuilds the continuo views that read it.{activeTab === 'history' && " History below shows this node's runs, full refreshes included."}
        </div>
      )}

      {runState === 'error' && runError && (
        <div className="info-strip info-strip--error">{runError}</div>
      )}

      {outage && (
        <div className={`info-strip ${outage.state === 'missing' ? 'info-strip--error' : 'info-strip--warning'}`}>
          <span className="info-strip__icon">⚠</span>
          {outage.state === 'missing' ? 'Missing in production' : 'Stale'}
          {outage.since ? ` since ${formatTime(outage.since)}` : ''}, after <code>{outage.seed_node_id}</code> was created again
        </div>
      )}

      <main className="page-content">
        {activeTab === 'data-contract' && <NodeDataContractPanel project={project} schema={schema} table={table} />}
        {activeTab === 'history' && (
          <section className="detail-card">
            <div className="section-header">
              <div className="section-header__main">
                <span className="section-header__title">Node history</span>
                <span className="section-header__count">{stats.total}</span>
                {time && <SystemsLegend split={time} runtime={runtime} />}
              </div>
              <div className="section-header__sub">
                {stats.successRatePct !== null ? `${stats.successRatePct}% succeeded` : 'no terminal runs'}
                {' · '}{wholeMedianText(medians)}
                {' · '}p95 {p95 === null ? '—' : formatMilliseconds(p95)}
                {stats.lastRunAt && <>{' · '}last {formatRelative(stats.lastRunAt)}</>}
              </div>
            </div>
            {watched && (
              <WatchedAttempt run={watched} medians={medians} openQueryList={openLiveQueryList} onNews={onNews} />
            )}
            <RunChart runs={runs} medians={medians} />
            {runs.length === 0 ? (
              <p className="empty">No runs yet on this node.</p>
            ) : (
              <div className="times-table-wrap">
                <table className="nodes-table times-table">
                  <thead>
                    <tr>
                      <th>Run created</th>
                      <th>Kind</th>
                      <th>Status</th>
                      <th>Attempt</th>
                      <th>Time</th>
                      <SystemHeads runtime={runtime} />
                      <th>Image tag</th>
                      <th>Logs</th>
                    </tr>
                  </thead>
                  <tbody>
                    {runs.map(r => (
                      <NodeRunRow key={r.task_id} run={r} project={project} longest={longest} medians={medians} openAttempts={openAttempts} />
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        )}
      </main>
    </div>
  );
}
