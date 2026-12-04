import { useCallback, useEffect, useMemo, useRef, useState, type KeyboardEvent } from 'react';
import DormantRunButton, { type RunErrorHandler } from './DormantRunButton';
import NodeTypeIcon, { isExternalNodeType } from './NodeTypeIcon';
import { parseNodeId } from './detail-page-helpers';
import { buildBoxes, compareIds, type Box } from './graph-boxes';
import { chipStyle, nodeLookOf, type FocusRole } from './node-look';
import { projectOfNode } from './project-helpers';
import { layoutProjectRows, type RowsBox, type RowsChip } from './project-rows-layout';
import type { GraphEdge, GraphNode } from './types';

// The latest view boxes every node by its project, the first part of its id,
// and an unknown-external node, which has no project, in no box.
const groupOfNode = (node: GraphNode): string | null =>
  isExternalNodeType(node.node_type) ? null : projectOfNode(node.node_id);

const nodesWord = (n: number) => (n === 1 ? '1 node' : `${n} nodes`);
const tableOf = (nodeId: string) => parseNodeId(nodeId).table_name || nodeId;
const TITLE_NAMES = 10;
const NO_PROJECT_COLOR = '#94a3b8';

// A closed box's hover title: up to 10 table names in id order, a dormant
// node's followed by "(dormant)", then how many more it holds.
function boxTitle(box: Box, nodeById: Map<string, GraphNode>): string {
  const names = [...box.nodeIds]
    .sort(compareIds)
    .map((id) => tableOf(id) + (nodeById.get(id)?.dormant ? ' (dormant)' : ''));
  const shown = names.slice(0, TITLE_NAMES);
  if (names.length > TITLE_NAMES) shown.push(`and ${names.length - TITLE_NAMES} more`);
  return shown.join('\n');
}

function sameSet(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
  return a.size === b.size && [...a].every((id) => b.has(id));
}

interface Props {
  graphNodes: GraphNode[];
  graphEdges: GraphEdge[];
  selectedNodeId: string | null;
  onNodeSelect: (nodeId: string | null) => void;
  projectColors: Map<string, string>;
}

// A schedule's latest graph as project rows: one row per project, the boxes of
// a project in its row, in columns that follow the order the work runs, and
// unknown-external nodes in a first row of their own. A click opens a box in
// place; its nodes are chips with the arrows between them. The view keeps its
// own set of open boxes, which survives the poll; the selected node is the
// page's.
export default function ProjectRowsGraph({ graphNodes, graphEdges, selectedNodeId, onNodeSelect, projectColors }: Props) {
  const boxGraph = useMemo(() => buildBoxes(graphNodes, graphEdges, groupOfNode), [graphNodes, graphEdges]);
  const nodeById = useMemo(() => new Map(graphNodes.map((n) => [n.node_id, n])), [graphNodes]);
  const sortedIds = useMemo(() => [...nodeById.keys()].sort(compareIds), [nodeById]);
  // A graph of one box shows it open, with no close control, and then no box
  // counts as open.
  const onlyBox = boxGraph.boxes.length === 1 ? boxGraph.boxes[0].id : null;
  const selectedBox = selectedNodeId ? boxGraph.boxOf.get(selectedNodeId) ?? null : null;

  const [openBoxes, setOpenBoxes] = useState<ReadonlySet<string>>(() => new Set());
  const [searchQuery, setSearchQuery] = useState('');
  // Why the run the latest ▶ press asked for did not start, named by its node;
  // null while no press has failed, and once another press is made.
  const [runError, setRunError] = useState<{ nodeId: string; message: string } | null>(null);
  const handleRunError = useCallback<RunErrorHandler>((nodeId, message) => {
    setRunError(message === null ? null : { nodeId, message });
  }, []);
  const scrollRef = useRef<HTMLDivElement | null>(null);
  // The node a search found, scrolled into view once its chip is drawn.
  const scrollTargetRef = useRef<string | null>(null);

  // A box that no longer exists after a poll drops out of the open boxes, and
  // the box of the selected node opens and stays open.
  useEffect(() => {
    setOpenBoxes((prev) => {
      const exists = new Set(boxGraph.boxes.map((b) => b.id));
      const next = new Set([...prev].filter((id) => exists.has(id)));
      if (selectedBox && !onlyBox) next.add(selectedBox);
      return sameSet(prev, next) ? prev : next;
    });
  }, [boxGraph, selectedBox, onlyBox]);

  const shownOpen = useMemo(() => {
    if (onlyBox) return new Set([onlyBox]);
    const exists = new Set(boxGraph.boxes.map((b) => b.id));
    const shown = new Set([...openBoxes].filter((id) => exists.has(id)));
    if (selectedBox) shown.add(selectedBox);
    return shown;
  }, [boxGraph, openBoxes, selectedBox, onlyBox]);

  const layout = useMemo(
    () => layoutProjectRows(sortedIds, graphEdges, boxGraph, shownOpen),
    [sortedIds, graphEdges, boxGraph, shownOpen],
  );

  useEffect(() => {
    const target = scrollTargetRef.current;
    if (!target) return;
    const el = scrollRef.current?.querySelector(`[data-node-id="${CSS.escape(target)}"]`);
    if (!el) return;
    scrollTargetRef.current = null;
    el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'smooth' });
  }, [layout]);

  // The selected node's direct upstream (parents: "depends on") and
  // downstream (children: "required by") nodes.
  const { parents, children } = useMemo(() => {
    const ups = new Set<string>();
    const downs = new Set<string>();
    if (selectedNodeId) {
      for (const e of graphEdges) {
        if (e.to_node_id === selectedNodeId) ups.add(e.from_node_id);
        if (e.from_node_id === selectedNodeId) downs.add(e.to_node_id);
      }
    }
    return { parents: ups, children: downs };
  }, [graphEdges, selectedNodeId]);

  const nodeRole = (nodeId: string): FocusRole => {
    if (!selectedNodeId) return null;
    if (nodeId === selectedNodeId) return 'selected';
    if (parents.has(nodeId)) return 'parent';
    if (children.has(nodeId)) return 'child';
    return 'dim';
  };
  // A closed box holding a direct upstream node of the selected node reads
  // "depends on", one holding a direct downstream node "required by", one
  // holding both "depends on", and every other closed box is dimmed.
  const boxRole = (box: Box): FocusRole => {
    if (!selectedNodeId || box.nodeIds.includes(selectedNodeId)) return null;
    if (box.nodeIds.some((id) => parents.has(id))) return 'parent';
    if (box.nodeIds.some((id) => children.has(id))) return 'child';
    return 'dim';
  };
  // An arrow into the selected node comes from what it depends on, an arrow
  // out of it goes to what requires it, so each takes that role.
  const arrowRole = (from: string, to: string): string => {
    if (!selectedNodeId) return 'base';
    if (to === selectedNodeId) return 'parent';
    if (from === selectedNodeId) return 'child';
    return 'dim';
  };

  const openBox = (boxId: string) => setOpenBoxes((prev) => new Set(prev).add(boxId));
  const closeBox = (boxId: string) => {
    setOpenBoxes((prev) => {
      const next = new Set(prev);
      next.delete(boxId);
      return next;
    });
    // A selection inside the box would point at a node no longer on screen.
    if (selectedBox === boxId) onNodeSelect(null);
  };

  const resetLayout = () => {
    setOpenBoxes(new Set());
    if (selectedBox) onNodeSelect(null);
    if (scrollRef.current) {
      scrollRef.current.scrollLeft = 0;
      scrollRef.current.scrollTop = 0;
    }
  };

  const search = (next: string) => {
    const previous = searchQuery;
    setSearchQuery(next);
    // Emptying the search box drops the selection the search made. This is
    // done on the change, never on mount, so a selection made elsewhere on
    // the page survives the view mounting.
    if (next === '') {
      if (previous !== '') onNodeSelect(null);
      return;
    }
    const term = next.trim().toLowerCase();
    if (!term) return;
    const match = sortedIds.find((id) => id.toLowerCase().includes(term));
    if (!match) {
      onNodeSelect(null);
      return;
    }
    const boxId = boxGraph.boxOf.get(match);
    if (boxId && !onlyBox) openBox(boxId);
    scrollTargetRef.current = match;
    onNodeSelect(match);
  };

  const selectChip = (nodeId: string) => onNodeSelect(nodeId === selectedNodeId ? null : nodeId);
  const boxById = new Map(boxGraph.boxes.map((b) => [b.id, b]));

  return (
    <>
      <div className="graph-search-strip">
        <input
          className="graph-search-input"
          placeholder="Search nodes…"
          value={searchQuery}
          onChange={(e) => search(e.target.value)}
        />
        {/* Offered once a box is open, the one thing on the view to undo. */}
        {openBoxes.size > 0 && !onlyBox && (
          <button className="btn btn--secondary" onClick={resetLayout} type="button">
            Reset layout
          </button>
        )}
      </div>

      {runError && (
        <div className="info-strip info-strip--error graph-run-error" role="alert">
          {`Could not run ${tableOf(runError.nodeId)}: ${runError.message}`}
        </div>
      )}

      <div className="rows-scroll" ref={scrollRef}>
        <div className="rows-stage" style={{ width: layout.width, height: layout.height }}>
          {layout.bands.map((b) => (
            <div key={b.column} className="rows-band" style={{ left: b.left, top: b.top, width: b.width, height: b.height }} />
          ))}
          {layout.rows.map((row) => (
            <div
              key={row.key}
              className={row.outside ? 'rows-label rows-label--outside' : 'rows-label'}
              data-row={row.key}
              style={{ top: row.top, height: row.height, width: layout.labelWidth }}
            >
              {!row.outside && (
                <span
                  className="rows-label__dot"
                  style={{ background: projectColors.get(row.group ?? '') ?? NO_PROJECT_COLOR }}
                />
              )}
              <span className="rows-label__name">{row.label}</span>
            </div>
          ))}
          <svg className="rows-arrows" width={layout.width} height={layout.height} aria-hidden="true">
            <defs>
              {['base', 'parent', 'child', 'dim'].map((tone) => (
                <marker
                  key={tone}
                  id={`rows-arrowhead-${tone}`}
                  className={`rows-arrowhead rows-arrowhead--${tone}`}
                  viewBox="0 0 10 10"
                  refX="9"
                  refY="5"
                  markerWidth="7"
                  markerHeight="7"
                  orient="auto-start-reverse"
                >
                  <path d="M 0 0 L 10 5 L 0 10 z" />
                </marker>
              ))}
            </defs>
            {layout.arrows.map((a) => {
              const tone = arrowRole(a.from, a.to);
              return (
                <path
                  key={`${a.from}\n${a.to}`}
                  className={`rows-arrow rows-arrow--${tone}`}
                  data-from={a.from}
                  data-to={a.to}
                  d={a.path}
                  markerEnd={`url(#rows-arrowhead-${tone})`}
                />
              );
            })}
          </svg>
          {layout.boxes.map((rect) => {
            const box = boxById.get(rect.boxId)!;
            const accent = projectColors.get(box.group) ?? NO_PROJECT_COLOR;
            return rect.open
              ? <OpenBox key={rect.boxId} rect={rect} box={box} accent={accent} closable={!onlyBox} onClose={closeBox} />
              : (
                <ClosedBox
                  key={rect.boxId}
                  rect={rect}
                  box={box}
                  accent={accent}
                  role={boxRole(box)}
                  title={boxTitle(box, nodeById)}
                  onOpen={openBox}
                />
              );
          })}
          {layout.chips.map((rect) => (
            <NodeChip
              key={rect.nodeId}
              rect={rect}
              node={nodeById.get(rect.nodeId)!}
              role={nodeRole(rect.nodeId)}
              onSelect={selectChip}
              onRunError={handleRunError}
            />
          ))}
        </div>
      </div>
    </>
  );
}

function ClosedBox({ rect, box, accent, role, title, onOpen }: {
  rect: RowsBox;
  box: Box;
  accent: string;
  role: FocusRole;
  title: string;
  onOpen: (boxId: string) => void;
}) {
  const names = box.nodeIds.map(tableOf);
  return (
    <button
      type="button"
      className={role ? `rows-box rows-box--${role}` : 'rows-box'}
      data-box-id={box.id}
      aria-expanded={false}
      title={title}
      style={{ left: rect.x, top: rect.y, width: rect.width, height: rect.height, borderLeftColor: accent }}
      onClick={() => onOpen(box.id)}
    >
      <span className="rows-box__count">{nodesWord(names.length)}</span>
      <span className="rows-box__preview">{names.slice(0, 2).join(', ')}</span>
      {names.length > 2 && <span className="rows-box__more">{`+${names.length - 2} more`}</span>}
    </button>
  );
}

function OpenBox({ rect, box, accent, closable, onClose }: {
  rect: RowsBox;
  box: Box;
  accent: string;
  closable: boolean;
  onClose: (boxId: string) => void;
}) {
  const count = nodesWord(box.nodeIds.length);
  return (
    <div
      className="rows-open"
      data-box-id={box.id}
      style={{ left: rect.x, top: rect.y, width: rect.width, height: rect.height, borderLeftColor: accent }}
    >
      {closable ? (
        <button type="button" className="rows-open__header" aria-expanded onClick={() => onClose(box.id)}>
          <span>{count}</span> <span className="rows-open__close">close ▴</span>
        </button>
      ) : (
        <div className="rows-open__header">{count}</div>
      )}
    </div>
  );
}

function NodeChip({ rect, node, role, onSelect, onRunError }: {
  rect: RowsChip;
  node: GraphNode;
  role: FocusRole;
  onSelect: (nodeId: string) => void;
  onRunError: RunErrorHandler;
}) {
  const look = nodeLookOf(node);
  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    e.preventDefault();
    onSelect(node.node_id);
  };
  return (
    <div
      role="button"
      tabIndex={0}
      className="rows-chip"
      data-node-id={node.node_id}
      title={look.title}
      style={{ left: rect.x, top: rect.y, width: rect.width, height: rect.height, ...chipStyle(look, role) }}
      onClick={() => onSelect(node.node_id)}
      onKeyDown={onKeyDown}
    >
      {look.iconType && <NodeTypeIcon nodeType={look.iconType} />}
      <span className="rows-chip__name">{look.label}</span>
      {look.chip && <span className={`graph-node-chip graph-node-chip--${look.chip}`}>{look.chip}</span>}
      {look.runByHand && <DormantRunButton nodeId={node.node_id} onRunError={onRunError} />}
    </div>
  );
}
