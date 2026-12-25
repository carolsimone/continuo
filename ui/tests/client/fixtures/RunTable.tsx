import type { ComponentProps } from 'react';
import RunNodeTable from '../../../src/client/RunNodeTable';
import { useOpenAttempts } from '../../../src/client/attempt-stages/useOpenAttempts';

// RunTable is the run page's node table with what a person opens in it kept above it,
// as the run view keeps it.
export default function RunTable(props: Omit<ComponentProps<typeof RunNodeTable>, 'openAttempts'>) {
  return <RunNodeTable {...props} openAttempts={useOpenAttempts()} />;
}
