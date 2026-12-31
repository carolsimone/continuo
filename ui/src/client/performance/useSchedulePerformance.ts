import { useState } from 'react';
import { useRetriedRead } from '../detail-page/useRetriedRead';
import { useActiveTab } from '../Tabs';
import type { SchedulePerformance } from '../types';
import { useAddressParam } from '../useAddressParam';

// How many of its last runs a schedule's times can be shown of.
export const RUN_CHOICES = [7, 14, 30];
const DEFAULT_RUNS = 14;

// How long a schedule took the last times it ran to its end and where that time went, for its
// Performance tab. How many such runs is the page's address to say (?runs=30), and setRuns
// changes it in place. The times are read while the tab is open, again with a new refreshKey,
// and kept while another tab is. A read that fails keeps the times already shown and is made
// again until it lands. performance is null until one has, and performanceOf is the number of
// runs it was asked for, which is not runs until the read of a new choice lands. An undefined
// name reads nothing.
export function useSchedulePerformance(name: string | undefined, refreshKey: number): {
  performance: SchedulePerformance | null;
  performanceOf: number | null;
  runs: number;
  setRuns: (runs: number) => void;
  readFailed: boolean;
} {
  const [namedRuns, setNamedRuns] = useAddressParam('runs', 'replace');
  const isOpen = useActiveTab('panel', 'run', ['performance']) === 'performance';
  const [read, setRead] = useState<{ performance: SchedulePerformance; runs: number } | null>(null);

  const named = Number(namedRuns);
  const runs = RUN_CHOICES.includes(named) ? named : DEFAULT_RUNS;
  const setRuns = (chosen: number) => setNamedRuns(chosen === DEFAULT_RUNS ? null : String(chosen));

  const readFailed = useRetriedRead<SchedulePerformance>(
    name && isOpen ? `/api/schedules/${encodeURIComponent(name)}/performance?runs=${runs}` : null,
    performance => setRead({ performance, runs }),
    refreshKey,
  );

  return { performance: read?.performance ?? null, performanceOf: read?.runs ?? null, runs, setRuns, readFailed };
}
