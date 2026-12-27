import type { CSSProperties, ReactNode } from 'react';
import { Link, useLocation } from 'react-router';
import type { WireOperation } from '../server/shared/operation';
import { nodePagePath } from './node-helpers';
import type { DetailMode } from './detail-page-helpers';
import type { NodeDetailFrom } from './types';

// ScheduleNodeLink is a link from a schedule's page to the page of one of its nodes. It
// carries the address of the schedule's page, so the node page's way back leads to what
// that page shows now: the run, the view, the filter. operation is what a task of a run
// did to the node, and opens the history that task belongs to. A click on the link does
// not reach the row it stands in.
export default function ScheduleNodeLink({ schedule, mode = 'run', nodeId, operation, className, title, style, children }: {
  schedule: string;
  mode?: DetailMode;
  nodeId: string;
  operation?: WireOperation;
  className?: string;
  title?: string;
  style?: CSSProperties;
  children: ReactNode;
}) {
  const { search } = useLocation();
  const from: NodeDetailFrom = { type: 'schedule', name: schedule, mode, search };
  return (
    <Link
      to={nodePagePath(nodeId, operation)}
      state={{ from }}
      className={className}
      title={title}
      style={style}
      onClick={e => e.stopPropagation()}
    >
      {children}
    </Link>
  );
}
