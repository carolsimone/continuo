import { useCallback, useEffect, useRef, useState } from 'react';
import { readJson } from '../read-json';
import type { ScheduleSummary } from '../types';
import { useRetriedRead } from './useRetriedRead';

const FOLLOW_INTERVAL_MS = 5000;

// The id a dashboard card passes as navigation state: the schedule's last run
// (null when it never ran), or undefined when the page was opened without one.
function hintedLastRunId(locationState: unknown): string | null | undefined {
  if (locationState == null) return undefined;
  return ((locationState as { last_run_id?: string | null } | null)?.last_run_id ?? null);
}

// The schedule's last run, for one schedule's page: its id, undefined until it
// is known, null when the schedule list names none. The dashboard card passes
// the id as navigation state so the lookup can be skipped; without it the id is
// read from the schedule list. The state is read once, when the page arrives at
// the schedule. A read that fails leaves the id as it was and is made again
// until it lands.
//
// The schedule list is read again every 5 s, and on refreshLastRun, so the page
// learns of a run started after it arrived, from this page or from anywhere
// else. A list that names no run leaves the run as it is.
export function useLastRun(
  name: string | undefined,
  locationState: unknown,
): {
  lastRunId: string | null | undefined;
  readFailed: boolean;
  refreshLastRun: () => Promise<void>;
} {
  const [hinted] = useState(() => hintedLastRunId(locationState));
  const [lastRunId, setLastRunId] = useState<string | null | undefined>(hinted);
  const [followFailed, setFollowFailed] = useState(false);
  const startedReads = useRef(0);
  const newestLanded = useRef(0);

  // A read can outlast the 5 s, so reads overlap: an answer older than the
  // newest one that has landed changes nothing.
  const refreshLastRun = useCallback(async () => {
    if (!name) return;
    const read = ++startedReads.current;
    try {
      const data = await readJson<{ schedules: ScheduleSummary[] }>('/api/schedules');
      if (read < newestLanded.current) return;
      newestLanded.current = read;
      setFollowFailed(false);
      const newest = (data.schedules || []).find((schedule) => schedule.schedule_name === name)?.last_run_id;
      if (newest) setLastRunId(newest);
    } catch {
      if (read < newestLanded.current) return;
      newestLanded.current = read;
      setFollowFailed(true);
    }
  }, [name]);

  useEffect(() => {
    const timer = window.setInterval(() => { void refreshLastRun(); }, FOLLOW_INTERVAL_MS);
    return () => window.clearInterval(timer);
  }, [refreshLastRun]);

  const listFailed = useRetriedRead<{ schedules: ScheduleSummary[] }>(
    name && hinted === undefined ? '/api/schedules' : null,
    (data) => {
      const match = (data.schedules || []).find((schedule) => schedule.schedule_name === name);
      setLastRunId(match?.last_run_id ?? null);
    },
  );

  return { lastRunId, readFailed: listFailed || followFailed, refreshLastRun };
}
