import { useCallback, useEffect, useRef, useState } from 'react';
import { Link } from 'react-router';
import { ScheduleSummary, SchedulesResponse, ScheduleTopologySummary, TopologyListResponse } from './types';
import SchedulerCard from './SchedulerCard';
import ScheduleTile from './ScheduleTile';
import DormantTile from './DormantTile';
import Tabs, { useActiveTab } from './Tabs';
import ReleasesPanel from './ReleasesPanel';
import NodesCatalogPanel from './NodesCatalogPanel';
import RemediationPanel from './RemediationPanel';
import { fetchFixes } from './remediation-api';
import PageHeader from './PageHeader';
import { readJson } from './read-json';

export default function DashboardPage() {
  const [schedules, setSchedules] = useState<ScheduleSummary[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [topologies, setTopologies] = useState<ScheduleTopologySummary[]>([]);
  const [topologiesError, setTopologiesError] = useState<string | null>(null);
  // Dormant nodes of the live release: nodes continuo builds that belong to no
  // schedule.
  const [dormantNodeCount, setDormantNodeCount] = useState(0);
  const [nodeTotal, setNodeTotal] = useState(0);
  const [openPrCount, setOpenPrCount] = useState(0);

  // Reads of /api/schedules are numbered as they are sent. An answer is shown
  // only when no later read has been shown already: a poll that was in flight
  // when a card asked for a fresh read (after a start or a cancel) can answer
  // after that read, and must not put back the state from before the action.
  const schedulesSent = useRef(0);
  const schedulesShown = useRef(0);
  const loadSchedules = useCallback(() => {
    const seq = ++schedulesSent.current;
    const isStale = () => seq < schedulesShown.current;
    readJson<SchedulesResponse>('/api/schedules')
      .then((data) => {
        if (isStale()) return;
        schedulesShown.current = seq;
        setSchedules(data.schedules || []);
        setLoaded(true);
        setError(null);
      })
      .catch(e => { if (!isStale()) setError(e.message); });
  }, []);

  useEffect(() => {
    loadSchedules();
    const id = setInterval(loadSchedules, 5000);
    return () => clearInterval(id);
  }, [loadSchedules]);

  useEffect(() => {
    const fetch_ = () =>
      readJson<TopologyListResponse>('/api/topology/schedules')
        .then((data) => {
          setTopologies(data.schedules || []);
          setDormantNodeCount(Number(data.dormant_node_count) || 0);
          setTopologiesError(null);
        })
        .catch(e => setTopologiesError(e.message));

    fetch_();
    const id = setInterval(fetch_, 5000);
    return () => clearInterval(id);
  }, []);

  const tabSpecs = [
    { slug: 'runs', label: 'Runs', count: schedules.length },
    { slug: 'nodes', label: 'Nodes', count: nodeTotal },
    { slug: 'topology', label: 'Topology', count: topologies.length },
    { slug: 'releases', label: 'Releases' },
    { slug: 'remediation', label: 'Remediation', count: openPrCount > 0 ? openPrCount : undefined },
  ];
  const activeTab = useActiveTab('tab', 'runs', tabSpecs.map(t => t.slug));

  // Nodes-tab count badge: fetched on mount and whenever a tab is opened.
  // No recurring poll — the full node-list aggregation must not run every 5s.
  useEffect(() => {
    fetch('/api/nodes?limit=1')
      .then(r => r.json())
      .then((data: { total_count?: number }) => setNodeTotal(data.total_count || 0))
      .catch(() => {});
  }, [activeTab]);

  // Remediation-tab count badge: open remediation PRs — fixes whose PR is
  // up on GitHub and awaiting a human (pr_state='open'). The server filters, so
  // the count is the returned list length. The pill is omitted when it is zero.
  // Fetched on mount only; no poll — open-PR counts change only when the
  // close-loop reconciler runs, and fix arrivals are infrequent.
  useEffect(() => {
    fetchFixes({ pr_state: 'open' })
      .then(fixes => setOpenPrCount((fixes || []).length))
      .catch(() => {});
  }, []);

  // Connection liveness, not a wall clock: reflects whether the dashboard is
  // still receiving data from the schedules poll. 'live' once a poll has
  // succeeded, 'reconnecting' after a failed poll, 'connecting' before the
  // first response lands.
  const liveState = error ? 'reconnecting' : loaded ? 'live' : 'connecting';
  const liveLabel =
    liveState === 'live' ? 'Live'
      : liveState === 'reconnecting' ? 'Reconnecting…'
      : 'Connecting…';

  return (
    <div className="page">
      <PageHeader
        brandAsTitle
        actions={
          <>
            <Link className="btn btn--secondary" to="/workers">Workers</Link>
            <span className={`live-badge live-badge--${liveState}`}>● {liveLabel}</span>
          </>
        }
      />
      <main className="page-content page-content--readable">
        <Tabs param="tab" defaultSlug="runs" tabs={tabSpecs} />
        {activeTab === 'runs' && (
          <>
            {error && <div className="info-strip info-strip--error">{error}</div>}
            {loaded && schedules.length === 0 && !error && (
              <div className="info-strip info-strip--neutral">
                <span className="info-strip__icon" aria-hidden="true">ⓘ</span>
                No schedules yet. A schedule appears when a promoted release has a model with a dbt tag.
              </div>
            )}
            {schedules.map(s => (
              <SchedulerCard key={s.schedule_name} schedule={s} onRunChanged={loadSchedules} />
            ))}
          </>
        )}
        {activeTab === 'topology' && (
          <>
            {topologiesError && (
              <div className="info-strip info-strip--error">
                <span className="info-strip__icon">⚠</span> {topologiesError}
              </div>
            )}
            {!topologiesError && topologies.length === 0 && dormantNodeCount === 0 && (
              <div className="info-strip info-strip--neutral">
                <span className="info-strip__icon">ⓘ</span>
                No topology loaded yet — push a dbt manifest to populate.
              </div>
            )}
            {!topologiesError && (topologies.length > 0 || dormantNodeCount > 0) && (
              <div className="schedule-tile-grid">
                {topologies.map((s) => (
                  <ScheduleTile key={s.schedule_name} summary={s} />
                ))}
                {dormantNodeCount > 0 && <DormantTile count={dormantNodeCount} />}
              </div>
            )}
          </>
        )}
        {activeTab === 'releases' && <ReleasesPanel />}
        {activeTab === 'nodes' && <NodesCatalogPanel />}
        {activeTab === 'remediation' && <RemediationPanel />}
      </main>
    </div>
  );
}
