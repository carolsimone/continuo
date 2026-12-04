// PROTOTYPE — throwaway. Variant A, "Canvas boxes": the spec of #1042 as
// written. A React Flow canvas, laid out left to right by dagre's compound
// graph; a click on a closed box opens it in place into a frame.
import { useEffect, useMemo, useState } from 'react';
import {
  Background, Handle, MarkerType, MiniMap, Position, ReactFlow,
  useEdgesState, useNodesState, useReactFlow, type Edge, type Node, type NodeProps,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import * as dagre from 'dagre';
import NodeTypeIcon from '../../NodeTypeIcon';
import type { GraphEdge, GraphNode } from '../../types';
import { boxTitle, buildBoxes, externalNameOf, nodesWord, projectOf, tableOf } from './graph-boxes.prototype';

const NODE_W = 160;
const NODE_H = 40;
const BOX_W = 200;
const BOX_H = 52;
const HEADER = 30;
const PAD = 12;

type Role = 'selected' | 'parent' | 'child' | 'dim' | null;

interface VariantProps {
  nodes: GraphNode[];
  edges: GraphEdge[];
  colors: Map<string, string>;
  selectedNodeId: string | null;
  onNodeSelect: (id: string | null) => void;
  onState: (s: string) => void;
}

function ClosedBox({ data }: NodeProps) {
  const d = data as { project: string; count: number; accent: string; title: string };
  return (
    <div className="graph-project-vertex" title={d.title}>
      <Handle type="target" position={Position.Left} style={{ opacity: 0 }} />
      <span className="graph-project-vertex-dot" style={{ background: d.accent }} />
      <span className="graph-project-vertex-name">{d.project}</span>
      <span className="graph-project-vertex-count">{nodesWord(d.count)}</span>
      <Handle type="source" position={Position.Right} style={{ opacity: 0 }} />
    </div>
  );
}

function Frame({ data }: NodeProps) {
  const d = data as { project: string; count: number; accent: string; onClose: () => void };
  return (
    <div className="protoA-frame">
      <button type="button" className="protoA-frame__header nodrag" onClick={d.onClose} title="Close this box">
        <span className="graph-project-vertex-dot" style={{ background: d.accent }} />
        <span className="graph-project-vertex-name">{d.project}</span>
        <span className="graph-project-vertex-count">{nodesWord(d.count)}</span>
        <span className="protoA-frame__close">close ▴</span>
      </button>
    </div>
  );
}

const nodeTypes = { closedBox: ClosedBox, frame: Frame };

function nodeLabel(n: GraphNode) {
  if (projectOf(n) === null) {
    return (
      <div className="graph-node-label">
        <span>{externalNameOf(n.node_id)}</span>
        <span className="graph-node-chip graph-node-chip--external">external</span>
      </div>
    );
  }
  return (
    <div className="graph-node-label">
      <NodeTypeIcon nodeType={n.node_type} />
      <span>{tableOf(n.node_id)}</span>
      {n.dormant && <span className="graph-node-chip graph-node-chip--dormant">dormant</span>}
    </div>
  );
}

function nodeStyle(n: GraphNode, role: Role): React.CSSProperties {
  const external = projectOf(n) === null;
  const base: React.CSSProperties = {
    width: NODE_W, fontSize: 12, borderRadius: 8, borderWidth: '1.5px', borderStyle: 'solid',
    borderColor: external || n.dormant ? '#94a3b8' : '#d1d5db',
    background: external ? '#e2e8f0' : n.dormant ? '#f1f5f9' : '#fff',
    color: n.dormant ? '#475569' : undefined,
    transition: 'opacity .15s',
  };
  if (role === 'selected') return { ...base, background: '#eef2ff', borderColor: '#6366f1', borderWidth: '2px', boxShadow: '0 0 0 3px rgba(99,102,241,.25)' };
  if (role === 'parent') return { ...base, background: '#eef2ff', borderColor: '#a5b4fc' };
  if (role === 'child') return { ...base, background: '#f0fdf4', borderColor: '#86efac' };
  if (role === 'dim') return { ...base, opacity: 0.25 };
  return base;
}

function boxStyle(accent: string, role: Role): React.CSSProperties {
  const shadow = role === 'parent' ? '0 0 0 3px rgba(165,180,252,.6)' : role === 'child' ? '0 0 0 3px rgba(134,239,172,.6)' : undefined;
  return {
    width: BOX_W, padding: '10px 10px', borderRadius: 10, background: '#fff', cursor: 'pointer',
    borderWidth: '1.5px', borderStyle: 'solid', borderColor: '#d1d5db',
    borderLeftWidth: '5px', borderLeftColor: accent, boxShadow: shadow, opacity: role === 'dim' ? 0.25 : 1,
  };
}

export default function VariantA({ nodes, edges, colors, selectedNodeId, onNodeSelect, onState }: VariantProps) {
  const bg = useMemo(() => buildBoxes(nodes, edges), [nodes, edges]);
  const byId = useMemo(() => new Map(nodes.map((n) => [n.node_id, n])), [nodes]);
  const flat = bg.cycle || bg.boxes.length <= 1;
  const [open, setOpen] = useState<Set<string>>(new Set());
  const [search, setSearch] = useState('');
  const [focusTarget, setFocusTarget] = useState<string | 'all' | null>('all');
  const { fitView } = useReactFlow();

  // A box that no longer exists drops out; the selected node's box opens.
  useEffect(() => {
    setOpen((prev) => {
      const next = new Set([...prev].filter((b) => bg.boxes.some((x) => x.id === b)));
      const sel = selectedNodeId ? bg.boxOf.get(selectedNodeId) : undefined;
      if (sel) next.add(sel);
      return next.size === prev.size && [...next].every((b) => prev.has(b)) ? prev : next;
    });
  }, [bg, selectedNodeId]);

  const layout = useMemo(() => {
    const g = new dagre.graphlib.Graph({ compound: true });
    g.setGraph({ rankdir: 'LR', nodesep: 36, ranksep: 90, marginx: 20, marginy: 20 });
    g.setDefaultEdgeLabel(() => ({}));
    for (const box of [...bg.boxes].sort((a, b) => a.id.localeCompare(b.id))) {
      if (flat || open.has(box.id)) {
        if (!flat) g.setNode(box.id, {});
        for (const n of [...box.nodeIds].sort()) {
          g.setNode(n, { width: NODE_W, height: NODE_H });
          if (!flat) g.setParent(n, box.id);
        }
      } else {
        g.setNode(box.id, { width: BOX_W, height: BOX_H });
      }
    }
    for (const id of bg.plainIds) if (!g.hasNode(id)) g.setNode(id, { width: NODE_W, height: NODE_H });
    const end = (id: string) => {
      const b = bg.boxOf.get(id);
      return b && !flat && !open.has(b) ? b : id;
    };
    const seen = new Set<string>();
    const dEdges: { from: string; to: string }[] = [];
    for (const e of [...edges].sort((a, b) => (a.from_node_id + a.to_node_id).localeCompare(b.from_node_id + b.to_node_id))) {
      const from = end(e.from_node_id);
      const to = end(e.to_node_id);
      if (from === to || seen.has(`${from}>${to}`) || !byId.has(e.from_node_id) || !byId.has(e.to_node_id)) continue;
      seen.add(`${from}>${to}`);
      dEdges.push({ from, to });
      g.setEdge(from, to);
    }
    dagre.layout(g);

    const parents = new Set(edges.filter((e) => e.to_node_id === selectedNodeId).map((e) => e.from_node_id));
    const children = new Set(edges.filter((e) => e.from_node_id === selectedNodeId).map((e) => e.to_node_id));
    const nodeRole = (id: string): Role =>
      !selectedNodeId ? null : id === selectedNodeId ? 'selected' : parents.has(id) ? 'parent' : children.has(id) ? 'child' : 'dim';
    const boxRole = (ids: string[]): Role =>
      !selectedNodeId ? null : ids.some((i) => parents.has(i)) ? 'parent' : ids.some((i) => children.has(i)) ? 'child' : 'dim';

    const rf: Node[] = [];
    for (const box of bg.boxes) {
      const accent = colors.get(box.project) ?? '#94a3b8';
      if (!flat && open.has(box.id)) {
        const c = g.node(box.id);
        const fx = c.x - c.width / 2 - PAD;
        const fy = c.y - c.height / 2 - HEADER - PAD / 2;
        rf.push({
          id: box.id, type: 'frame', position: { x: fx, y: fy },
          data: { project: box.project, count: box.nodeIds.length, accent, onClose: () => closeBox(box.id) },
          style: { width: c.width + 2 * PAD, height: c.height + HEADER + PAD * 1.5, borderLeftColor: accent },
          className: 'protoA-frame-node', selectable: false,
        });
        for (const n of box.nodeIds) {
          const p = g.node(n);
          rf.push({
            id: n, parentId: box.id, position: { x: p.x - NODE_W / 2 - fx, y: p.y - NODE_H / 2 - fy },
            data: { label: nodeLabel(byId.get(n)!) }, style: nodeStyle(byId.get(n)!, nodeRole(n)),
            sourcePosition: Position.Right, targetPosition: Position.Left,
          });
        }
      } else if (!flat) {
        const p = g.node(box.id);
        rf.push({
          id: box.id, type: 'closedBox', position: { x: p.x - BOX_W / 2, y: p.y - BOX_H / 2 },
          data: { project: box.project, count: box.nodeIds.length, accent, title: boxTitle(box, byId) },
          style: boxStyle(accent, boxRole(box.nodeIds)),
        });
      } else {
        for (const n of box.nodeIds) {
          const p = g.node(n);
          rf.push({
            id: n, position: { x: p.x - NODE_W / 2, y: p.y - NODE_H / 2 }, data: { label: nodeLabel(byId.get(n)!) },
            style: nodeStyle(byId.get(n)!, nodeRole(n)), sourcePosition: Position.Right, targetPosition: Position.Left,
          });
        }
      }
    }
    for (const id of bg.plainIds) {
      const p = g.node(id);
      rf.push({
        id, position: { x: p.x - NODE_W / 2, y: p.y - NODE_H / 2 }, data: { label: nodeLabel(byId.get(id)!) },
        style: nodeStyle(byId.get(id)!, nodeRole(id)), sourcePosition: Position.Right, targetPosition: Position.Left,
        domAttributes: { title: 'A table continuo reads and does not build.' },
      });
    }
    const touches = (end: string, id: string | null) => !!id && (end === id || bg.boxOf.get(id) === end);
    const rfEdges: Edge[] = dEdges.map((e) => {
      const toSel = !!selectedNodeId && e.to === selectedNodeId;
      const fromSel = !!selectedNodeId && e.from === selectedNodeId;
      const color = toSel ? '#818cf8' : fromSel ? '#4ade80' : '#cbd5e1';
      const dim = !!selectedNodeId && !toSel && !fromSel && !touches(e.from, selectedNodeId) && !touches(e.to, selectedNodeId);
      return {
        id: `${e.from}>${e.to}`, source: e.from, target: e.to,
        style: { stroke: color, strokeWidth: toSel || fromSel ? 2 : 1.5, opacity: dim ? 0.25 : 1 },
        markerEnd: { type: MarkerType.ArrowClosed, color, width: 16, height: 16 },
      };
    });
    return { rf, rfEdges };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bg, byId, colors, edges, flat, open, selectedNodeId]);

  const closeBox = (id: string) => {
    setOpen((prev) => {
      const next = new Set(prev);
      next.delete(id);
      return next;
    });
    if (selectedNodeId && bg.boxOf.get(selectedNodeId) === id) onNodeSelect(null);
    setFocusTarget('all');
  };

  const [rfNodes, setRfNodes, onNodesChange] = useNodesState<Node>(layout.rf);
  const [rfEdges, setRfEdges, onEdgesChange] = useEdgesState<Edge>(layout.rfEdges);
  useEffect(() => {
    setRfNodes(layout.rf);
    setRfEdges(layout.rfEdges);
  }, [layout, setRfNodes, setRfEdges]);

  useEffect(() => {
    if (!focusTarget) return;
    const t = setTimeout(() => {
      if (focusTarget === 'all') fitView({ padding: 0.08, duration: 300 });
      else fitView({ nodes: [{ id: focusTarget }], padding: 0.6, maxZoom: 1.3, duration: 300 });
      setFocusTarget(null);
    }, 120);
    return () => clearTimeout(t);
  }, [focusTarget, layout, fitView]);

  useEffect(() => {
    const sel = selectedNodeId ? ` · selected: ${tableOf(selectedNodeId)}` : '';
    onState(flat ? `${nodes.length} nodes, drawn plain${bg.cycle ? ' (cycle found)' : ''}${sel}` : `${bg.boxes.length} boxes · ${open.size} open${sel}`);
  }, [bg, flat, nodes.length, onState, open, selectedNodeId]);

  const runSearch = (term: string) => {
    setSearch(term);
    if (!term.trim()) {
      onNodeSelect(null);
      return;
    }
    const match = [...byId.keys()].sort().find((id) => id.toLowerCase().includes(term.toLowerCase()));
    if (!match) return;
    const b = bg.boxOf.get(match);
    if (b) setOpen((prev) => new Set([...prev, b]));
    onNodeSelect(match);
    setFocusTarget(match);
  };

  return (
    <>
      <div className="graph-search-strip">
        <input className="graph-search-input" placeholder="Search nodes…" value={search} onChange={(e) => runSearch(e.target.value)} />
        {open.size > 0 && (
          <button type="button" className="btn btn--secondary" onClick={() => { setOpen(new Set()); onNodeSelect(null); setFocusTarget('all'); }}>
            Reset layout
          </button>
        )}
      </div>
      <div className="graph-viewport">
        <ReactFlow
          nodes={rfNodes}
          edges={rfEdges}
          nodeTypes={nodeTypes}
          onNodesChange={onNodesChange}
          onEdgesChange={onEdgesChange}
          onNodeClick={(_, n) => {
            if (n.type === 'closedBox') {
              setOpen((prev) => new Set([...prev, n.id]));
              setFocusTarget('all');
            } else if (n.type !== 'frame') {
              onNodeSelect(n.id === selectedNodeId ? null : n.id);
            }
          }}
          fitView
          fitViewOptions={{ padding: 0.08 }}
          minZoom={0.15}
          maxZoom={2}
          proOptions={{ hideAttribution: true }}
        >
          <Background color="#e2e8f0" gap={24} />
          <MiniMap nodeColor={(n) => (n.type === 'closedBox' ? '#e5e7eb' : n.type === 'frame' ? 'transparent' : '#cbd5e1')} />
        </ReactFlow>
      </div>
    </>
  );
}
