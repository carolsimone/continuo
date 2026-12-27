import type { ComponentProps } from 'react';
import RunSwimlane from '../../../src/client/RunSwimlane';
import RunPage from './RunPage';

// RunLanes is the run page's graph of a run of the schedule daily.
export default function RunLanes({ address, ...props }: Omit<ComponentProps<typeof RunSwimlane>, 'schedule'> & { address?: string }) {
  return <RunPage address={address}><RunSwimlane {...props} schedule="daily" /></RunPage>;
}
