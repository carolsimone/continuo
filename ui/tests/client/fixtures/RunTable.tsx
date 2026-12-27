import type { ComponentProps } from 'react';
import RunNodeTable from '../../../src/client/RunNodeTable';
import { useOpenAttempts } from '../../../src/client/attempt-stages/useOpenAttempts';
import RunPage from './RunPage';

type Props = ComponentProps<typeof RunNodeTable>;
type GivenProps = Omit<Props, 'schedule' | 'openAttempts' | 'nodeTypes'> & Partial<Pick<Props, 'nodeTypes'>>;

const NO_TYPE_KNOWN: Props['nodeTypes'] = new Map();

// RunTable is the run page's node table with what a person opens in it kept above it,
// as the run view keeps it. A test that says nothing of the nodes' types has nodes of
// unknown type.
export default function RunTable({ address, ...props }: GivenProps & { address?: string }) {
  return <RunPage address={address}><Table {...props} /></RunPage>;
}

function Table({ nodeTypes = NO_TYPE_KNOWN, ...props }: GivenProps) {
  return <RunNodeTable {...props} schedule="daily" nodeTypes={nodeTypes} openAttempts={useOpenAttempts()} />;
}
