import { useCallback, useMemo, useState } from 'react';
import { Navigate, useLocation, useNavigate, useParams } from 'react-router';
import {
  DetailMode,
  isTerminalStatus,
  resolveActiveGraph,
  groupAttemptsByTask,
  runFailureLabel,
  formatStatusLabel,
  graphBadgeClass,
  graphBadgeLabel as graphBadgeLabelOf,
  graphCardState as graphCardStateOf,
  runTabState,
  driftLabelOf,
  runActions,
} from './detail-page-helpers';
import { getDriftState } from './drift-helpers';
import { useActionRequestId, type ActionRequestId, type RequestIdHolder } from './request-id';
import DetailActions from './detail-page/DetailActions';
import DetailHeader from './detail-page/DetailHeader';
import LatestView from './detail-page/LatestView';
import RunView from './detail-page/RunView';
import PastRunStrip from './detail-page/PastRunStrip';
import UnknownRunStrip from './detail-page/UnknownRunStrip';
import { useLastRun } from './detail-page/useLastRun';
import { useScheduleGraph } from './detail-page/useScheduleGraph';
import { RUNS_PAGE_SIZE, useScheduleRuns } from './detail-page/useScheduleRuns';
import { useProjectTree } from './detail-page/useProjectTree';
import { useManualRun } from './detail-page/useManualRun';
import { useShownRun, type PageRun } from './detail-page/useShownRun';
import { useAddressParam } from './useAddressParam';
import { useSchedulePerformance } from './performance/useSchedulePerformance';
import RebaseDialog from './RebaseDialog';
import RerunDialog from './RerunDialog';

interface DetailPageProps {
  mode?: DetailMode;
}

// A schedule's page. Its address says what it shows: the run (run), the open
// tab (panel), and the view and the filter of the run's nodes (view, status,
// search). Each schedule gets its own ScheduleDetail, so arriving at another
// schedule starts from empty page state, while a navigation to another tab,
// view or filter keeps it. Another run in the address has its own tasks and
// attempts, no selected node and every project closed. The Start run button's
// request id is held here, above that boundary: a press that got no answer and
// is repeated after the page left the schedule and came back still sends the
// same id. So is each dormant node's run request id, by node id, which the
// latest graph's ▶ sends.
export default function DetailPage({ mode = 'run' }: DetailPageProps) {
  const { name } = useParams<{ name: string }>();
  const requestId = useActionRequestId();
  const [runRequestIds] = useState(() => new Map<string, RequestIdHolder>());
  return (
    <ScheduleDetail key={name} name={name} mode={mode} requestId={requestId} runRequestIds={runRequestIds} />
  );
}

function ScheduleDetail({ name, mode, requestId, runRequestIds }: {
  name: string | undefined;
  mode: DetailMode;
  requestId: ActionRequestId;
  runRequestIds: Map<string, RequestIdHolder>;
}) {
  const navigate = useNavigate();
  const location = useLocation();

  const { lastRunId, readFailed: lastRunReadFailed, refreshLastRun } = useLastRun(name, location.state);
  // The run the address names; without one the page follows the newest run.
  const [namedRunId, setNamedRunId] = useAddressParam('run', 'push');
  const {
    shown, newest, isNewestKnown, isPast, isUnknown, tasks, attempts, tasksRead, readFailed: runReadFailed, liveReadFailed,
    keepRun, pastRunsVersion,
  } = useShownRun({ name, lastRunId, namedRunId, mode });
  const pastRunId = isPast ? namedRunId : null;
  const { graph, graphState, promotionSeq } = useScheduleGraph(name, mode);
  const { runs, runsPage, setRunsPage, runsCount, readFailed: runsReadFailed } = useScheduleRuns(name, pastRunsVersion);
  // The page of the latest graph has no tabs, so it reads no performance.
  const performance = useSchedulePerformance(mode === 'run' ? name : undefined, pastRunsVersion);
  const manualRun = useManualRun(name, lastRunId, requestId, refreshLastRun);
  // A read of this page is failing and being retried. The one of the live numbers is told
  // apart: the run and its rows are on the page without it.
  const readFailed = lastRunReadFailed || graphState === 'error' || runsReadFailed || runReadFailed || performance.readFailed;
  const [rerunState, setRerunState] = useState<'idle' | 'success'>('idle');
  const [rebaseState, setRebaseState] = useState<'idle' | 'success'>('idle');
  // The open dialog and the run it was opened for. Another run on the page, which the
  // browser's Back can bring, closes it: what the dialog says is of its own run.
  const [openDialog, setOpenDialog] = useState<{ action: 'rerun' | 'rebase'; runId: string } | null>(null);
  if (openDialog && openDialog.runId !== shown.id) setOpenDialog(null);

  const activeGraph = resolveActiveGraph({
    mode, scheduleGraph: graph, liveRunGraph: newest.graph, selectedRunGraph: shown.graph, selectedRunId: namedRunId,
  });
  const tree = useProjectTree(activeGraph, tasks, namedRunId);
  const attemptsByTask = useMemo(() => groupAttemptsByTask(attempts), [attempts]);

  // The Rerun and Rebase dialogs post their run themselves; once one is
  // accepted the dialog closes and the page's button shows the success.
  const handleRerunSubmitted = useCallback(() => {
    setOpenDialog(null);
    setRerunState('success');
    setTimeout(() => setRerunState('idle'), 3000);
    void refreshLastRun();
  }, [refreshLastRun]);
  const handleRebaseSubmitted = useCallback(() => {
    setOpenDialog(null);
    setRebaseState('success');
    setTimeout(() => setRebaseState('idle'), 3000);
    void refreshLastRun();
  }, [refreshLastRun]);
  const closeDialog = useCallback(() => setOpenDialog(null), []);

  const liveRunExists = !!newest.run && !isTerminalStatus(newest.run.status);

  // The page shows the newest run when its address names none. An active run the schedule list
  // does not name is the exception: neither the list nor Past runs have it, so a page opened
  // without it in the address would not find it.
  const returnToNewest = () => setNamedRunId(!lastRunId && liveRunExists && newest.id ? newest.id : null);

  // What the row of a run in Past runs says of it describes the run until, and unless, the
  // page reads the run itself.
  const handleSelectRun = (runId: string | null) => {
    if (runId === null) {
      // On a schedule the list names no run for, a press on the newest run, on screen already,
      // changes nothing, whether it is active or has ended.
      if (lastRunId || newest.id !== namedRunId) returnToNewest();
      return;
    }
    const chosen = runs.find((run) => run.run_id === runId);
    if (chosen) keepRun(chosen);
    setNamedRunId(runId);
  };

  const statusOf = ({ id, run }: PageRun) =>
    run?.status || (id === null ? 'never run' : readFailed ? 'unavailable' : 'loading');
  const shouldRenderGraph = !!activeGraph && activeGraph.nodes.length > 0;
  // The run Rerun and Rebase act on. A status still being read is null.
  const runOnScreen = shown.id && !isUnknown ? { run_id: shown.id, status: shown.run?.status ?? null } : null;
  const actions = runActions({
    run: runOnScreen,
    // While the page looks for the newest run, it cannot tell whether the shown one is.
    lastRunId: isNewestKnown ? newest.id : undefined,
    liveRunExists,
    driftState: getDriftState(shown.graph?.run_promotion_seq, shown.graph?.latest_promotion_seq),
  });
  const graphBadge = graphBadgeLabelOf({ mode, selectedRun: isPast ? shown.run : null, liveRunExists, activeGraph });
  const driftLabel = driftLabelOf(newest.graph);
  const pastRuns = {
    runs,
    liveRunId: liveRunExists ? newest.id ?? null : null,
    liveStatus: liveRunExists ? formatStatusLabel(statusOf(newest)) : null,
    selectedRunId: namedRunId,
    onSelectRun: handleSelectRun,
    page: runsPage,
    pageSize: RUNS_PAGE_SIZE,
    total: runsCount,
    onPageChange: setRunsPage,
  };

  // The address can name a run of another schedule. The page of that schedule shows it.
  const scheduleOfRun = namedRunId ? shown.run?.schedule_name : undefined;
  if (scheduleOfRun && scheduleOfRun !== name) {
    const page = `/schedule/${encodeURIComponent(scheduleOfRun)}${mode === 'latest' ? '/latest' : ''}`;
    return <Navigate to={page + location.search} replace />;
  }

  return (
    <div className="page">
      <DetailHeader
        name={name}
        status={isUnknown ? 'not found' : statusOf(shown)}
        failureLabel={runFailureLabel(shown.run?.failure_reason)}
        driftLabel={driftLabel}
        mode={mode}
        promotionSeq={promotionSeq}
        onBack={() => navigate('/')}
      />

      <main className="page-content">
        <DetailActions
          name={name}
          liveRunExists={liveRunExists}
          manualRun={manualRun}
          rerun={actions.rerun}
          rebase={actions.rebase}
          rerunState={rerunState}
          rebaseState={rebaseState}
          onOpenRerun={() => { if (shown.id) setOpenDialog({ action: 'rerun', runId: shown.id }); }}
          onOpenRebase={() => { if (shown.id) setOpenDialog({ action: 'rebase', runId: shown.id }); }}
        />

        {(readFailed || liveReadFailed) && (
          <div className="info-strip info-strip--warning" role="status">
            <span className="info-strip__icon">⚠</span>
            Can&apos;t read the latest data from the server. Retrying every 5 seconds.
          </div>
        )}

        {openDialog?.action === 'rerun' && (
          <RerunDialog
            runId={openDialog.runId}
            releaseId={shown.run?.release_id}
            driftLabel={driftLabel}
            projectColors={tree.projectColors}
            onClose={closeDialog}
            onSubmitted={handleRerunSubmitted}
          />
        )}
        {openDialog?.action === 'rebase' && (
          <RebaseDialog
            runId={openDialog.runId}
            driftLabel={driftLabel}
            projectColors={tree.projectColors}
            onClose={closeDialog}
            onSubmitted={handleRebaseSubmitted}
          />
        )}

        {shown.id && isUnknown && (
          <UnknownRunStrip runId={shown.id} onReturn={namedRunId ? returnToNewest : undefined} />
        )}
        {isPast && (
          <PastRunStrip
            run={shown.run ?? { completed_at: null, created_at: null, status: null }}
            liveRunExists={liveRunExists}
            onReturn={returnToNewest}
          />
        )}

        {mode === 'latest' ? (
          <LatestView
            name={name}
            activeGraph={activeGraph}
            graphCardState={graphCardStateOf({
              selectedRunId: pastRunId, runGraph: shown.graph, shouldRenderGraph, graphState, selectedRunGraphFailed: runReadFailed,
            })}
            graphBadge={graphBadge}
            graphBadgeClass={graphBadgeClass(graphBadge, isPast ? shown.run?.status : undefined)}
            selectedNodeId={tree.selectedNodeId}
            selectedRunId={pastRunId}
            lastRunId={newest.id}
            projectColors={tree.projectColors}
            onNodeSelect={tree.handleNodeSelect}
            runRequestIds={runRequestIds}
            pastRuns={pastRuns}
          />
        ) : (
          <RunView
            schedule={name ?? ''}
            // The Run tab summarises a run's task set. With nothing yet to
            // summarise it must not render RunProgressHeader over an empty
            // list, which would read as a fake "0 of 0 nodes complete / 0%".
            state={runTabState({
              isUnknown, lastRunId: shown.id, taskCount: tasks.length, tasksRead, selectedRunId: namedRunId, runGraph: shown.graph, readFailed,
            })}
            selectedRunId={pastRunId}
            releaseId={shown.run?.release_id}
            run={shown.run}
            tasks={tasks}
            attemptsByTask={attemptsByTask}
            activeGraph={activeGraph}
            runGraph={shown.graph}
            projects={tree.projects}
            expandedProjects={tree.effectiveExpandedProjects}
            onProjectToggle={tree.handleProjectToggle}
            pastRuns={pastRuns}
            performance={{ schedule: name ?? '', ...performance }}
          />
        )}
      </main>
    </div>
  );
}
