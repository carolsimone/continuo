import { useState } from 'react';
import type { RunSummary } from '../types';
import { useRetriedRead } from './useRetriedRead';

// Past runs shown per page; also bounds the height of the run list.
export const RUNS_PAGE_SIZE = 10;

// One page of the schedule's past runs, newest first. `runsTotal` is the
// schedule's full run count (null until the first page arrives, and while the
// answer carries none); `runsCount` falls back to the rows read. `newestPastRun`
// is the first run of the first page as that page was last read, also while
// another page is shown: undefined until it is read, null when the schedule has
// no past run. A read that
// fails keeps the page already shown and is made again until it lands. A new
// refreshKey reads the page again.
export function useScheduleRuns(name: string | undefined, refreshKey?: number): {
  runs: RunSummary[];
  newestPastRun: RunSummary | null | undefined;
  runsTotal: number | null;
  runsPage: number;
  setRunsPage: (page: number) => void;
  runsCount: number;
  readFailed: boolean;
} {
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [newestPastRun, setNewestPastRun] = useState<RunSummary | null | undefined>(undefined);
  const [runsPage, setRunsPage] = useState(0);
  const [runsTotal, setRunsTotal] = useState<number | null>(null);

  const readFailed = useRetriedRead<{ runs: RunSummary[]; total_count?: number }>(
    name ? `/api/schedules/${name}/runs?limit=${RUNS_PAGE_SIZE}&offset=${runsPage * RUNS_PAGE_SIZE}` : null,
    (data) => {
      setRuns(data.runs || []);
      if (runsPage === 0) setNewestPastRun(data.runs?.[0] ?? null);
      setRunsTotal(typeof data.total_count === 'number' ? data.total_count : null);
    },
    refreshKey,
  );

  return { runs, newestPastRun, runsTotal, runsPage, setRunsPage, runsCount: runsTotal ?? runs.length, readFailed };
}
