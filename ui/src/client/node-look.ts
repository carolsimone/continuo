// How a single node of a schedule's latest graph looks, decided in one place:
// its fill, border, label, the tag on its top border and its hover title. A
// node type adds one entry to NODE_TYPE_LOOKS. The latest graph paints no run
// status, so each look stands in for one.
import type { NodeType } from '../server/generated/vocabulary.gen';
import { externalNodeName, parseNodeId } from './detail-page-helpers';
import { dormantTitle } from './node-helpers';
import type { GraphNode } from './types';

// The tag on a node's top border, naming a node of no schedule.
export type NodeTag = 'external' | 'dormant';

export interface NodeLook {
  fill: string;
  border: string;
  // The text colour, or null for the default.
  text: string | null;
  // The node type whose family icon the node shows, or null for none.
  iconType: string | null;
  label: string;
  tag: NodeTag | null;
  title: string;
  // Whether the node carries the ▶ that runs it by hand.
  runByHand: boolean;
}

interface KindLook {
  fill: string;
  border: string;
  icon: boolean;
  label: (node: GraphNode) => string;
  tag: NodeTag | null;
  title: (node: GraphNode) => string;
  // Whether a dormant node of this kind takes the dormant look.
  takesDormantLook: boolean;
}

// A node's table name: everything after its project and schema, so a
// versioned dbt model reads `<name>.v<version>`.
export function tableNameOf(nodeId: string): string {
  return parseNodeId(nodeId).table_name || nodeId;
}

const tableName = (node: GraphNode) => tableNameOf(node.node_id);

// A node continuo builds: white, its type icon and its table name.
const BUILT: KindLook = {
  fill: '#fff',
  border: '#d1d5db',
  icon: true,
  label: tableName,
  tag: null,
  title: tableName,
  takesDormantLook: true,
};

// A table continuo reads and does not build: grey, named with its schema, the
// only way to tell two such tables of one name apart.
const UNKNOWN_EXTERNAL: KindLook = {
  fill: '#e2e8f0',
  border: '#94a3b8',
  icon: false,
  label: (node) => externalNodeName(node.node_id),
  tag: 'external',
  title: () => 'A table continuo reads and does not build. continuo does not know who builds it.',
  takesDormantLook: false,
};

export const NODE_TYPE_LOOKS: Readonly<Record<NodeType, KindLook>> = {
  'dbt-model': BUILT,
  'dbt-seed': BUILT,
  'dbt-snapshot': BUILT,
  'dbt-test': BUILT,
  'python-node': BUILT,
  'python-csv': BUILT,
  'python-api': BUILT,
  'unknown-external': UNKNOWN_EXTERNAL,
};

// A dormant node (one continuo builds that belongs to no schedule) keeps its
// kind's icon and label, light grey with muted text.
const DORMANT = { fill: '#f1f5f9', border: '#94a3b8', text: '#475569' };

// A node of an empty or unknown type looks like a built node with no icon.
export function nodeLookOf(node: GraphNode): NodeLook {
  const known = Object.prototype.hasOwnProperty.call(NODE_TYPE_LOOKS, node.node_type);
  const kind = known ? NODE_TYPE_LOOKS[node.node_type as NodeType] : BUILT;
  const dormant = kind.takesDormantLook && node.dormant;
  return {
    fill: dormant ? DORMANT.fill : kind.fill,
    border: dormant ? DORMANT.border : kind.border,
    text: dormant ? DORMANT.text : null,
    iconType: known && kind.icon ? node.node_type : null,
    label: kind.label(node),
    tag: dormant ? 'dormant' : kind.tag,
    title: dormant ? dormantTitle(node.last_run_at) : kind.title(node),
    runByHand: dormant,
  };
}
