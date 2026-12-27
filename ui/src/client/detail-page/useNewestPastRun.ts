import { useEffect, useState } from 'react';
import { readJson } from '../read-json';
import type { RunSummary } from '../types';

const POLL_INTERVAL_MS = 5000;

// The newest past run of the schedule name, for a schedule the schedule list names no run
// for: undefined until it is read, null when the schedule has no past run. It is read at once
// and again every 5 s, so the page learns of a run that ended anywhere. A null name reads
// nothing. A read that fails leaves the run as it was. A read can outlast the 5 s, so reads
// overlap: an answer older than the newest one that has landed changes nothing.
export function useNewestPastRun(name: string | null): { newestPastRun: RunSummary | null | undefined; readFailed: boolean } {
  const [newestPastRun, setNewestPastRun] = useState<RunSummary | null | undefined>(undefined);
  const [readFailed, setReadFailed] = useState(false);

  useEffect(() => {
    setReadFailed(false);
    if (name === null) return;
    let left = false;
    let startedReads = 0;
    let newestLanded = 0;

    const read = async () => {
      const thisRead = ++startedReads;
      const isStale = () => left || thisRead < newestLanded;
      try {
        const data = await readJson<{ runs: RunSummary[] }>(`/api/schedules/${encodeURIComponent(name)}/runs?limit=1&offset=0`);
        if (isStale()) return;
        setNewestPastRun(data.runs?.[0] ?? null);
        setReadFailed(false);
      } catch {
        if (isStale()) return;
        setReadFailed(true);
      }
      newestLanded = thisRead;
    };
    void read();
    const timer = window.setInterval(() => { void read(); }, POLL_INTERVAL_MS);

    return () => {
      left = true;
      window.clearInterval(timer);
    };
  }, [name]);

  return { newestPastRun, readFailed };
}
