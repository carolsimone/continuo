import { Fragment, useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { useLocation, useNavigate, useParams } from 'react-router';
import PageHeader from './PageHeader';
import Tabs, { useActiveTab } from './Tabs';
import NodeDataContractPanel from './NodeDataContractPanel';
import { useSingleNodeRun } from './useSingleNodeRun';
import type { NodeMedians, NodeOutage, NodeRun, NodeRunsResponse, NodeDetailFrom, NodesResponse } from './types';
import { kindLabel, computeNodeStats, dormantTitle, formatRelative, formatTimeout, tagOfImage } from './node-helpers';
import { isLiveAttempt, isTerminalStatus, latestAttempt, taskPillClass, taskStatusTitle } from './detail-page-helpers';
import LiveOutputPanel, { type LiveAttempt } from './live-output/LiveOutputPanel';
import { attemptLogHref } from './attempt-log';
import AttemptsRow from './attempt-stages/AttemptsRow';
import { aheadOfHistory, withLiveNumbers } from './attempt-stages/live-numbers';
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
// history. The row opens and closes the table of every attempt beneath it, which
// openAttempts keeps, and medians are the node's.
function NodeRunRow({ run: r, longest, medians, openAttempts }: {
  run: NodeRun;
  longest: number;
  medians: NodeMedians | undefined;
  openAttempts: OpenAttempts;
}) {
  const attempts = r.attempts ?? [];
  const runtime = runtimeName(r.node_type);
  const newest = latestAttempt(attempts);
  const toggle = newest && (() => openAttempts.toggleTask(r.task_id, newest.attempt));
  const isOpen = openAttempts.taskOf(r.task_id) !== undefined;
  const created = formatTime(r.created_at);
  const logHref = attemptLogHref(r, r.task_status === 'succeeded' || r.task_status === 'failed' || r.task_status === 'cancelled');

  return (
    <Fragment>
      <tr
        className={newest ? (isOpen ? 'nodes-row--no-border remediation-group--open' : '') : 'nodes-row--static'}
        onClick={toggle}
      >
        <td>
          <RowToggle label={`Attempts in the run created ${created}`} isOpen={isOpen} onToggle={toggle}>
            {created}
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

// withNumbers is the node's history with what the pod of one attempt told last.
function withNumbers(runs: NodeRun[], live: LiveAttempt | null): NodeRun[] {
  if (!live?.numbers) return runs;
  const { taskId, attempt, numbers } = live;
  return runs.map(r => (r.task_id !== taskId ? r : {
    ...r, attempts: r.attempts?.map(a => (a.attempt === attempt ? withLiveNumbers(a, numbers) : a)),
  }));
}

// WatchedAttempt shows an attempt while it runs: where its time went so far and what it uses
// now, beside the medians of its node, above its live output. run is its task, and onLive
// gets what its live output tells.
function WatchedAttempt({ run: { task_id, attempt, attempts = [], node_type }, medians, openQueryList, onLive }: {
  run: NodeRun;
  medians: NodeMedians | undefined;
  openQueryList: (taskId: string, attempt: number) => OpenQueryLists;
  onLive: (live: LiveAttempt) => void;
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
      <LiveOutputPanel key={`${task_id}/${attempt}`} taskId={task_id} attempt={attempt} onLive={onLive} />
    </div>
  );
}

const HISTORY_POLL_INTERVAL_MS = 5000;
// How often, and how many times, the page reads the history while the live output is ahead of it.
const CATCH_UP_INTERVAL_MS = 1000;
const CATCH_UP_POLLS = 10;
// How long a read of the history may take before a poll gives it up.
const HISTORY_ANSWER_LIMIT_MS = 10_000;

// The page's tabs, as the `tab` query parameter names them; History is the
// default and writes nothing to the URL.
const TAB_SLUGS = ['history', 'data-contract'];

export default function NodeDetailPage() {
  const { fqn } = useParams<{ fqn: string }>();
  const navigate = useNavigate();
  const location = useLocation();
  const navState = location.state as { from?: NodeDetailFrom; operation?: string } | null;
  const from = navState?.from;
  const navOperation = navState?.operation;
  const initialOperation: NodeOperation = isNodeOperation(navOperation) ? navOperation : 'run';

  let backLabel = '← Back to Nodes';
  let backPath = '/?tab=nodes';
  if (from?.type === 'schedule') {
    backLabel = `← Back to ${from.name}`;
    backPath = from.mode === 'latest' ? `/schedule/${from.name}/latest` : `/schedule/${from.name}`;
  }
  const [runs, setRuns] = useState<NodeRun[]>([]);
  // Whether runs holds the answer of the latest history read: false while a
  // read is in flight and after one failed.
  const [runsKnown, setRunsKnown] = useState(false);
  // The outage of the node's production object the latest history read
  // reported, null when it has none.
  const [outage, setOutage] = useState<NodeOutage | null>(null);
  // The medians of the node's last succeeded runs, of the history runs holds.
  const [medians, setMedians] = useState<NodeMedians>();
  const openAttempts = useOpenAttempts();
  const openLiveQueryList = useLiveQueryList();
  // What the live output of the attempt the page watches told last, null until one told
  // anything.
  const [live, setLive] = useState<LiveAttempt | null>(null);
  const [pickerOpen, setPickerOpen] = useState(false);
  const [operation, setOperation] = useState<NodeOperation>(initialOperation);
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
  // The history read under way, null while none is.
  const readRef = useRef<{ startedAt: number; controller: AbortController } | null>(null);
  const activeTab = useActiveTab('tab', 'history', TAB_SLUGS);

  const parts = (fqn ?? '').split('.');
  const project = parts[0] ?? '';
  const schema  = parts[1] ?? '';
  const table   = parts.slice(2).join('.');

  // The history route filters on run | test | build; a full refresh is a run
  // of the node, so its history is queried on the run dimension.
  const historyOperation = operation === 'full_refresh' ? 'run' : operation;

  // A poll leaves what the page holds in place until its answer lands, and when
  // the read fails, so the next poll can try again. It starts no read while another
  // one is under way, unless that one has had no answer for so long that none is likely
  // to come. Any other read takes the place of the one under way, which can be of
  // another node or operation, or from before the run a person just started.
  const fetchRuns = useCallback((poll = false) => {
    if (!project || !schema || !table) return;
    const underWay = readRef.current;
    if (poll && underWay && Date.now() - underWay.startedAt < HISTORY_ANSWER_LIMIT_MS) return;
    underWay?.controller.abort();
    const controller = new AbortController();
    const { signal } = controller;
    const read = { startedAt: Date.now(), controller };
    readRef.current = read;
    if (!poll) setRunsKnown(false);
    fetch(
      `/api/nodes/${encodeURIComponent(project)}/${encodeURIComponent(schema)}/${encodeURIComponent(table)}/runs?operation=${encodeURIComponent(historyOperation)}`,
      { signal },
    )
      .then(r => {
        if (!r.ok) throw new Error(`node history answered ${r.status}`);
        return r.json();
      })
      .then((data: NodeRunsResponse) => {
        if (signal.aborted) return;
        setRuns(data.tasks || []);
        setRunsKnown(Array.isArray(data.tasks));
        setOutage(data.outage ?? null);
        setMedians(data.medians);
      })
      .catch(() => {
        if (poll || signal.aborted) return;
        setRuns([]);
        setRunsKnown(false);
        setOutage(null);
        setMedians(undefined);
      })
      .finally(() => { if (readRef.current === read) readRef.current = null; });
  }, [project, schema, table, historyOperation]);

  useEffect(() => { fetchRuns(); }, [fetchRuns]);

  // While a row has not ended the history is read again every 5 s. When the live output is ahead
  // of it, it is read at once and then every second, until it has caught up or 10 s have passed.
  // When the live output then tells that the attempt has got further, this starts again.
  const historyInFlight = runs.some(r => !isTerminalStatus(r.task_status as RunStatus));
  const ahead = aheadOfHistory(runs, live);
  useEffect(() => {
    if (!historyInFlight) return;
    let timer = 0;
    const pollEvery = (interval: number, times = Infinity) => {
      timer = window.setInterval(() => {
        fetchRuns(true);
        times -= 1;
        if (times > 0) return;
        window.clearInterval(timer);
        pollEvery(HISTORY_POLL_INTERVAL_MS);
      }, interval);
    };
    if (ahead) {
      fetchRuns(true);
      pollEvery(CATCH_UP_INTERVAL_MS, CATCH_UP_POLLS);
    } else {
      pollEvery(HISTORY_POLL_INTERVAL_MS);
    }
    return () => window.clearInterval(timer);
  }, [historyInFlight, ahead, fetchRuns]);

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

  const canFullRefresh = FULL_REFRESH_NODE_TYPES.has(nodeType);

  // A full refresh selected via navigation state falls back to Run once the
  // node's type is known and does not support it.
  useEffect(() => {
    if (operation === 'full_refresh' && nodeType !== '' && !canFullRefresh) setOperation('run');
  }, [operation, nodeType, canFullRefresh]);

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
    fetchRuns();
    fetchNodeSummary();
  }, [fetchRuns, fetchNodeSummary]);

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
  const history = withNumbers(runs, live);
  const watched = watchedRun(history);
  const attemptsOfRuns = history.map(r => r.attempts ?? []);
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
          {outage.since ? ` since ${formatTime(outage.since)}` : ''}, after the load of <code>{outage.seed_node_id}</code>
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
              <WatchedAttempt run={watched} medians={medians} openQueryList={openLiveQueryList} onLive={setLive} />
            )}
            <RunChart runs={history} medians={medians} />
            {runs.length === 0 ? (
              <p className="empty">No runs yet on this node.</p>
            ) : (
              <div className="history-table-wrap">
                <table className="nodes-table history-table">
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
                    {history.map(r => (
                      <NodeRunRow key={r.task_id} run={r} longest={longest} medians={medians} openAttempts={openAttempts} />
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
