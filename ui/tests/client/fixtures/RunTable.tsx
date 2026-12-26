import type { ComponentProps } from 'react';
import RunNodeTable from '../../../src/client/RunNodeTable';
import { useOpenAttempts } from '../../../src/client/attempt-stages/useOpenAttempts';

type Props = ComponentProps<typeof RunNodeTable>;

const NO_TYPE_KNOWN: Props['nodeTypes'] = new Map();

// RunTable is the run page's node table with what a person opens in it kept above it,
// as the run view keeps it. A test that says nothing of the nodes' types has nodes of
// unknown type.
export default function RunTable({ nodeTypes = NO_TYPE_KNOWN, ...props }:
Omit<Props, 'openAttempts' | 'nodeTypes'> & Partial<Pick<Props, 'nodeTypes'>>) {
  return <RunNodeTable {...props} nodeTypes={nodeTypes} openAttempts={useOpenAttempts()} />;
}
