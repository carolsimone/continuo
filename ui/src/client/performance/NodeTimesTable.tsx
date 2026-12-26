import { Link, useLocation } from 'react-router';
import { medianText, noBreakdownMedianText } from '../attempt-stages/medians';
import { formatMilliseconds } from '../attempt-stages/stages';
import { SystemHeads, TimeParts } from '../attempt-stages/SystemColumns';
import type { Median, NodeDetailFrom, NodeSystemMedians } from '../types';

// NodeTimesTable lists the median time of each node of a schedule, whole and per system, over
// the given number of runs, in the order of nodes. It marks no node: the numbers stand below
// each other and the reader judges.
export default function NodeTimesTable({ schedule, nodes, runs }: {
  schedule: string;
  nodes: NodeSystemMedians[];
  runs: number;
}) {
  const { search } = useLocation();
  const from: NodeDetailFrom = { type: 'schedule', name: schedule, mode: 'run', search };
  return (
    <div className="times-table-wrap">
      <table className="nodes-table times-table">
        <thead>
          <tr>
            <th>Node</th>
            <th>Type</th>
            <th>Succeeded in</th>
            <th>Median total</th>
            <SystemHeads runtime="runtime" />
          </tr>
        </thead>
        <tbody>
          {nodes.map((node) => {
            const id = `${node.project_name}.${node.schema_name}.${node.table_name}`;
            const { no_breakdown_milliseconds: noBreakdown } = node;
            return (
              <tr key={id} className="nodes-row--static">
                <td>
                  <Link className="nodes-node-name" to={`/node/${encodeURIComponent(id)}`} state={{ from }}>{node.table_name}</Link>
                  <div className="nodes-node-schema">{node.project_name} · {node.schema_name}</div>
                </td>
                <Cell texts={[node.node_type]} />
                <Cell texts={[`${node.runs} of ${runs} ${runs === 1 ? 'run' : 'runs'}`]} />
                <Cell texts={[timeText(node, node.whole_milliseconds)]} strong />
                {/* One cell per system, in the order of SystemHeads. */}
                <Cell texts={[timeText(node, node.continuo_milliseconds)]} />
                <Cell texts={[timeText(node, node.kubernetes_milliseconds)]} />
                <Cell texts={[timeText(node, node.runtime_milliseconds), noBreakdownMedianText(noBreakdown, node)]} />
                <Cell texts={[timeText(node, node.warehouse_milliseconds) ?? (noBreakdown && 'no breakdown')]} />
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function timeText(node: NodeSystemMedians, median: Median | null): string | null {
  return median && medianText(median, node, formatMilliseconds);
}

// Cell is one cell of a node's row: each of texts that says something, one below the other, or
// "—" when none does.
function Cell({ texts, strong = false }: { texts: (string | null)[]; strong?: boolean }) {
  const said = texts.filter(Boolean);
  return (
    <td>
      {said.length === 0
        ? <span className="nodes-dash">—</span>
        : said.map(text => (
          <div key={text} className={`nodes-ts${strong ? ' node-times__total' : ''}`}><TimeParts text={text!} /></div>
        ))}
    </td>
  );
}
