// How a single node of a schedule's latest graph looks, decided in one place:
// its fill, border, label, the tag on its top border and its hover title. A
// node type adds one entry to NODE_TYPE_LOOKS. The latest graph paints no run
// status, so each look stands in for one.
import type { CSSProperties } from 'react';
import type { NodeType } from '../server/generated/vocabulary.gen';
import { externalNodeName, parseNodeId } from './detail-page-helpers';
import { dormantTitle } from './node-helpers';
import type { GraphNode } from './types';

// The tag on a chip's top border, naming a node of no schedule.
export type NodeChipTag = 'external' | 'dormant';

export interface NodeLook {
  fill: string;
  border: string;
  // The text colour, or null for the default.
  text: string | null;
  // The node type whose family icon the chip shows, or null for none.
  iconType: string | null;
  label: string;
  chip: NodeChipTag | null;
  title: string;
  // Whether the chip carries the ▶ that runs the node by hand.
  runByHand: boolean;
}

interface KindLook {
  fill: string;
  border: string;
  icon: boolean;
  label: (node: GraphNode) => string;
  chip: NodeChipTag | null;
  title: (node: GraphNode) => string;
  // Whether a dormant node of this kind takes the dormant look.
  takesDormantLook: boolean;
}

const tableName = (node: GraphNode) => parseNodeId(node.node_id).table_name || node.node_id;

// A node continuo builds: white, its type icon and its table name.
const BUILT: KindLook = {
  fill: '#fff',
  border: '#d1d5db',
  icon: true,
  label: tableName,
  chip: null,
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
  chip: 'external',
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

export function nodeLookOf(node: GraphNode): NodeLook {
  const kind = (NODE_TYPE_LOOKS as Readonly<Record<string, KindLook>>)[node.node_type] ?? BUILT;
  const dormant = kind.takesDormantLook && node.dormant;
  return {
    fill: dormant ? DORMANT.fill : kind.fill,
    border: dormant ? DORMANT.border : kind.border,
    text: dormant ? DORMANT.text : null,
    iconType: kind.icon ? node.node_type : null,
    label: kind.label(node),
    chip: dormant ? 'dormant' : kind.chip,
    title: dormant ? dormantTitle(node.last_run_at) : kind.title(node),
    runByHand: dormant,
  };
}

// The part a node plays for the selected node: the node itself, one it reads
// directly (parent: "depends on"), one that reads it directly (child:
// "required by"), or neither (dim). Null while no node is selected.
export type FocusRole = 'selected' | 'parent' | 'child' | 'dim' | null;

// A chip's colours: its look, which a focus role overrides. The border is
// always solid: a dashed border means a node outside the run on screen, and
// the latest graph shows no run.
export function chipStyle(look: NodeLook, role: FocusRole): CSSProperties {
  switch (role) {
    case 'dim':
      return { background: '#fff', borderColor: '#e5e7eb', borderWidth: '1px', borderStyle: 'solid', opacity: 0.2 };
    case 'selected':
      return {
        background: '#eef2ff', borderColor: '#6366f1', borderWidth: '2px', borderStyle: 'solid',
        boxShadow: '0 0 0 3px rgba(99, 102, 241, 0.25)',
      };
    case 'parent':
      return {
        background: '#eef2ff', borderColor: '#a5b4fc', borderWidth: '1.5px', borderStyle: 'solid',
        boxShadow: '0 0 0 2px rgba(165, 180, 252, 0.3)',
      };
    case 'child':
      return {
        background: '#f0fdf4', borderColor: '#86efac', borderWidth: '1.5px', borderStyle: 'solid',
        boxShadow: '0 0 0 2px rgba(134, 239, 172, 0.3)',
      };
    default:
      return {
        background: look.fill, borderColor: look.border, borderWidth: '1.5px', borderStyle: 'solid',
        ...(look.text ? { color: look.text } : {}),
      };
  }
}
