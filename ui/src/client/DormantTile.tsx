import { useNavigate } from 'react-router';

interface Props {
  // Dormant nodes of the live release: nodes continuo builds that belong to no
  // schedule. A run started by hand executes them, and any run whose task creates
  // the table of a seed or of a Python node again only rebuilds a dormant view or
  // materialized view below that node.
  count: number;
}

// The Topology tab's tile for the dormant nodes, after the schedule tiles: it
// opens the Nodes tab filtered to them.
export default function DormantTile({ count }: Props) {
  const navigate = useNavigate();
  return (
    <button type="button" className="schedule-tile" onClick={() => navigate('/?tab=nodes&dormant=1')}>
      <div className="schedule-tile__name">Dormant</div>
      <div className="schedule-tile__meta">
        {count} dormant {count === 1 ? 'node' : 'nodes'} · run by hand
      </div>
    </button>
  );
}
