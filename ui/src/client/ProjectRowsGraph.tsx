import { useCallback, useEffect, useMemo, useRef, useState, type CSSProperties } from 'react';
import DormantRunButton, { type RunErrorHandler } from './DormantRunButton';
import { RequestIdHolder } from './request-id';
import NodeTypeIcon, { isExternalNodeType } from './NodeTypeIcon';
import { NAMES_LISTED, directNeighbours, tableNameOf } from './detail-page-helpers';
import { buildBoxes, compareIds, type Box } from './graph-boxes';
import { nodeLookOf } from './node-look';
import { UNKNOWN_PROJECT_ACCENT, projectOfNode } from './project-helpers';
import { layoutProjectRows, type Rect, type RowsBox, type RowsChip } from './project-rows-layout';
import type { GraphEdge, GraphNode } from './types';

// The latest view boxes every node by its project, the first part of its id,
// and an unknown-external node, which has no project, in no box.
const groupOfNode = (node: GraphNode): string | null =>
  isExternalNodeType(node.node_type) ? null : projectOfNode(node.node_id);

const nodesWord = (n: number) => (n === 1 ? '1 node' : `${n} nodes`);

// The part a node or a closed box plays for the selected node: the node
// itself, what it reads directly (upstream: "depends on"), what reads it
// directly (downstream: "required by"), or neither (dim). Null while no node
// is selected.
type FocusRole = 'selected' | 'upstream' | 'downstream' | 'dim' | null;

// An arrow's colour: its focus role, or base while no node is selected.
const ARROW_TONES = ['base', 'upstream', 'downstream', 'dim'] as const;
type ArrowTone = (typeof ARROW_TONES)[number];

const rectStyle = (rect: Rect): CSSProperties => ({ left: rect.x, top: rect.y, width: rect.width, height: rect.height });

// A closed box's hover title: up to 10 table names in id order, a dormant
// node's followed by "(dormant)", then how many more it holds.
function boxTitle(box: Box, nodeById: Map<string, GraphNode>): string {
  const names = [...box.nodeIds]
    .sort(compareIds)
    .map((id) => tableNameOf(id) + (nodeById.get(id)?.dormant ? ' (dormant)' : ''));
  const shown = names.slice(0, NAMES_LISTED);
  if (names.length > NAMES_LISTED) shown.push(`and ${names.length - NAMES_LISTED} more`);
  return shown.join('\n');
}

function sameSet(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
  return a.size === b.size && [...a].every((id) => b.has(id));
}

// A row's React key: a project named "outside" must not share the outside
// row's key.
const rowKey = (group: string | null) => (group === null ? 'outside' : `group:${group}`);

interface Props {
  graphNodes: GraphNode[];
  graphEdges: GraphEdge[];
  selectedNodeId: string | null;
  onNodeSelect: (nodeId: string | null) => void;
  projectColors: Map<string, string>;
  // Each dormant node's run request id, by node id. The schedule page holds
  // the map, so the id of an unanswered press survives its ▶ being unmounted,
  // with a closed box or with the whole view while a past run loads.
  runRequestIds: Map<string, RequestIdHolder>;
}

// A schedule's latest graph as project rows: one row per project, the boxes of
// a project in its row, in columns that follow the order the work runs, and
// unknown-external nodes in a first row of their own. A click opens a box in
// place; its nodes are chips with the arrows between them. The view keeps its
// own set of open boxes, which survives the poll; the selected node is the
// page's.
export default function ProjectRowsGraph({
  graphNodes, graphEdges, selectedNodeId, onNodeSelect, projectColors, runRequestIds,
}: Props) {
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
  // The node a search found, or a node selected elsewhere on the page,
  // scrolled into view once its chip is drawn.
  const [scrollTarget, setScrollTarget] = useState<string | null>(null);
  // The node the view itself selected last, with a chip or a search, and the
  // selection it last saw: a new selection the view did not make, such as one
  // from the page's Selected node card, scrolls the graph to its node.
  const ownSelection = useRef<string | null>(null);
  const seenSelection = useRef(selectedNodeId);
  // The box whose toggle had focus when it opened or closed: its other toggle
  // takes the focus once drawn, so a keyboard user keeps their place.
  const [focusBox, setFocusBox] = useState<string | null>(null);
  const requestIdsOf = useCallback((nodeId: string) => {
    let holder = runRequestIds.get(nodeId);
    if (!holder) runRequestIds.set(nodeId, (holder = new RequestIdHolder()));
    return holder;
  }, [runRequestIds]);
  const searchRef = useRef<HTMLInputElement | null>(null);
  // The box the current search opened: closed before the search and not
  // touched by the user since. It closes once the match leaves it.
  const searchOpened = useRef<string | null>(null);
  // The node the current search selected, until a selection is made any
  // other way. Ending the search drops the selection only while the search
  // still holds it, as it closes only a box it opened.
  const searchSelection = useRef<string | null>(null);
  const selectFromView = (nodeId: string | null) => {
    ownSelection.current = nodeId;
    onNodeSelect(nodeId);
  };

  // A box that no longer exists after a poll drops out of the open boxes, and
  // the box of the selected node opens and stays open.
  useEffect(() => {
    const exists = new Set(boxGraph.boxes.map((b) => b.id));
    setOpenBoxes((prev) => {
      const next = new Set([...prev].filter((id) => exists.has(id)));
      if (selectedBox && !onlyBox) next.add(selectedBox);
      return sameSet(prev, next) ? prev : next;
    });
  }, [boxGraph, selectedBox, onlyBox]);

  useEffect(() => {
    if (selectedNodeId === seenSelection.current) return;
    seenSelection.current = selectedNodeId;
    if (selectedNodeId !== ownSelection.current) {
      if (selectedNodeId !== null) setScrollTarget(selectedNodeId);
      searchSelection.current = null;
    }
    ownSelection.current = null;
  }, [selectedNodeId]);

  // The open boxes on screen: the selected node's box is open from the render
  // that selects it, before the effect above records it. An id of a box that
  // no longer exists opens nothing.
  const shownOpen = useMemo(() => {
    if (onlyBox) return new Set([onlyBox]);
    return selectedBox ? new Set([...openBoxes, selectedBox]) : openBoxes;
  }, [openBoxes, selectedBox, onlyBox]);

  const layout = useMemo(
    () => layoutProjectRows(sortedIds, graphEdges, boxGraph, shownOpen),
    [sortedIds, graphEdges, boxGraph, shownOpen],
  );

  // Scrolls the graph's own area, never the page, so the chip of a search
  // match is centred in the part of the area right of the label column, which
  // stays on top at the left. It runs on the search that sets the target and
  // on every layout, so a match whose chip is already on screen scrolls at
  // once and one inside a box that opens scrolls once the box is laid out.
  useEffect(() => {
    const area = scrollRef.current;
    const chip = scrollTarget ? layout.chips.find((c) => c.nodeId === scrollTarget) : undefined;
    if (!area || !chip) return;
    setScrollTarget(null);
    // One call for both axes: two smooth scrolls in a row would cancel the
    // first.
    area.scrollTo({
      left: Math.max(0, chip.x + chip.width / 2 - (area.clientWidth + layout.labelWidth) / 2),
      top: Math.max(0, chip.y + chip.height / 2 - area.clientHeight / 2),
    });
  }, [scrollTarget, layout]);

  useEffect(() => {
    if (!focusBox) return;
    setFocusBox(null);
    const box = `[data-box-id="${CSS.escape(focusBox)}"]`;
    const toggle = scrollRef.current?.querySelector<HTMLElement>(`button.rows-box${box}, .rows-open${box} button.rows-open__header`);
    toggle?.focus();
  }, [focusBox, layout]);

  // The selected node's direct upstream and downstream nodes.
  const { upstream, downstream } = useMemo(() => {
    const neighbours = selectedNodeId ? directNeighbours(graphEdges, selectedNodeId) : { upstream: [], downstream: [] };
    return { upstream: new Set(neighbours.upstream), downstream: new Set(neighbours.downstream) };
  }, [graphEdges, selectedNodeId]);

  const nodeRole = (nodeId: string): FocusRole => {
    if (!selectedNodeId) return null;
    if (nodeId === selectedNodeId) return 'selected';
    if (upstream.has(nodeId)) return 'upstream';
    if (downstream.has(nodeId)) return 'downstream';
    return 'dim';
  };
  // A closed box holding a direct upstream node of the selected node reads
  // "depends on", one holding a direct downstream node "required by", one
  // holding both "depends on", and every other closed box is dimmed.
  const boxRole = (box: Box): FocusRole => {
    if (!selectedNodeId || box.nodeIds.includes(selectedNodeId)) return null;
    if (box.nodeIds.some((id) => upstream.has(id))) return 'upstream';
    if (box.nodeIds.some((id) => downstream.has(id))) return 'downstream';
    return 'dim';
  };
  // The selected node's box is open, so an arrow touching the node ends at its
  // chip: an arrow into it comes from what it depends on, one out of it goes
  // to what requires it.
  const arrowTone = (from: string, to: string): ArrowTone => {
    if (!selectedNodeId) return 'base';
    if (to === selectedNodeId) return 'upstream';
    if (from === selectedNodeId) return 'downstream';
    return 'dim';
  };

  const openBox = (boxId: string) => setOpenBoxes((prev) => new Set(prev).add(boxId));
  // A box the user opens, closes or clicks a chip in is theirs from then on,
  // even when a search opened it: the search no longer closes it.
  const releaseFromSearch = (boxId: string | undefined) => {
    if (boxId !== undefined && boxId === searchOpened.current) searchOpened.current = null;
  };
  // A box's toggle hands its focus to the box's other toggle, which replaces it.
  const toggleKeepingFocus = (boxId: string, toggle: HTMLElement, change: (boxId: string) => void) => {
    releaseFromSearch(boxId);
    if (toggle === document.activeElement) setFocusBox(boxId);
    change(boxId);
  };
  const closeBox = (boxId: string) => {
    setOpenBoxes((prev) => {
      const next = new Set(prev);
      next.delete(boxId);
      return next;
    });
    // A selection inside the box would point at a node no longer on screen.
    if (selectedBox === boxId) selectFromView(null);
  };

  // byKeyboard: the press came from Enter or Space (a click event with no
  // pointer count).
  const resetLayout = (button: HTMLElement, byKeyboard: boolean) => {
    // The button goes once no box is open, so focus a keyboard press left on
    // it moves to the search box. A click or tap leaves focus alone: focusing
    // the search box would open a phone's keyboard.
    if (byKeyboard && button === document.activeElement) searchRef.current?.focus();
    searchOpened.current = null;
    setOpenBoxes(new Set());
    if (selectedBox) selectFromView(null);
    scrollRef.current?.scrollTo({ left: 0, top: 0 });
  };

  // Moves the box the search opened along with the match: it closes once the
  // match leaves it, and the match's box opens, counting as the search's only
  // when it was closed. matchBox is null for no match, or a match in no box.
  const followMatch = (matchBox: string | null) => {
    const opened = searchOpened.current;
    if (matchBox === opened) return;
    searchOpened.current = matchBox !== null && !shownOpen.has(matchBox) ? matchBox : null;
    setOpenBoxes((prev) => {
      const next = new Set(prev);
      if (opened !== null) next.delete(opened);
      if (matchBox !== null) next.add(matchBox);
      return sameSet(prev, next) ? prev : next;
    });
  };

  const search = (next: string) => {
    setSearchQuery(next);
    const term = next.trim().toLowerCase();
    // A search box emptied, or left with only spaces, ends the search: the
    // box it opened closes, and the selection it made is dropped unless a
    // selection was made since. This is done on the change, never on mount,
    // so a selection made elsewhere on the page survives the view mounting.
    if (!term) {
      followMatch(null);
      if (searchSelection.current !== null && searchSelection.current === selectedNodeId) selectFromView(null);
      searchSelection.current = null;
      return;
    }
    const match = sortedIds.find((id) => id.toLowerCase().includes(term));
    followMatch(match && !onlyBox ? boxGraph.boxOf.get(match) ?? null : null);
    // A match that was the selection before the search is not the search's.
    const heldBefore = match === selectedNodeId && searchSelection.current !== match;
    searchSelection.current = match && !heldBefore ? match : null;
    if (!match) {
      selectFromView(null);
      return;
    }
    setScrollTarget(match);
    selectFromView(match);
  };

  const selectChip = (nodeId: string) => {
    releaseFromSearch(boxGraph.boxOf.get(nodeId));
    searchSelection.current = null;
    selectFromView(nodeId === selectedNodeId ? null : nodeId);
  };
  const boxById = new Map(boxGraph.boxes.map((b) => [b.id, b]));

  return (
    <>
      <div className="graph-search-strip">
        <input
          ref={searchRef}
          className="graph-search-input"
          placeholder="Search nodes…"
          value={searchQuery}
          onChange={(e) => search(e.target.value)}
        />
        {/* Offered once a box is open, the one thing on the view to undo. */}
        {openBoxes.size > 0 && !onlyBox && (
          <button className="btn btn--secondary" onClick={(e) => resetLayout(e.currentTarget, e.detail === 0)} type="button">
            Reset layout
          </button>
        )}
      </div>

      {runError && (
        <div className="info-strip info-strip--error graph-run-error" role="alert">
          {`Could not run ${tableNameOf(runError.nodeId)}: ${runError.message}`}
        </div>
      )}

      {/* The scroll padding keeps a box or chip that keyboard focus scrolls to
          clear of the label column. */}
      <div className="rows-scroll" ref={scrollRef} style={{ scrollPaddingLeft: layout.labelWidth }}>
        <div className="rows-stage" style={{ width: layout.width, height: layout.height }}>
          {layout.bands.map((b) => <div key={b.column} className="rows-band" style={rectStyle(b)} />)}
          {/* The label column stays at the left while the rows scroll sideways. */}
          <div className="rows-labels" style={{ width: layout.labelWidth, height: layout.height }}>
            {layout.rows.map((row) => (
              <div
                key={rowKey(row.group)}
                className={row.group === null ? 'rows-label rows-label--outside' : 'rows-label'}
                {...(row.group === null ? { 'data-outside': '' } : { 'data-group': row.group })}
                style={{ top: row.top, height: row.height }}
              >
                {row.group !== null && (
                  <span className="rows-label__dot" style={{ background: projectColors.get(row.group) ?? UNKNOWN_PROJECT_ACCENT }} />
                )}
                <span className="rows-label__name" title={row.label}>{row.label}</span>
              </div>
            ))}
          </div>
          <svg className="rows-arrows" width={layout.width} height={layout.height} aria-hidden="true">
            <defs>
              {ARROW_TONES.map((tone) => (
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
              const tone = arrowTone(a.from, a.to);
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
            const accent = projectColors.get(box.group) ?? UNKNOWN_PROJECT_ACCENT;
            return rect.open
              ? (
                <OpenBox
                  key={rect.boxId}
                  rect={rect}
                  box={box}
                  accent={accent}
                  closable={!onlyBox}
                  onClose={(toggle) => toggleKeepingFocus(box.id, toggle, closeBox)}
                />
              )
              : (
                <ClosedBox
                  key={rect.boxId}
                  rect={rect}
                  box={box}
                  accent={accent}
                  role={boxRole(box)}
                  title={boxTitle(box, nodeById)}
                  onOpen={(toggle) => toggleKeepingFocus(box.id, toggle, openBox)}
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
              requestIdsOf={requestIdsOf}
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
  onOpen: (toggle: HTMLElement) => void;
}) {
  const names = box.nodeIds.map(tableNameOf);
  return (
    <button
      type="button"
      className={role ? `rows-box rows-box--${role}` : 'rows-box'}
      data-box-id={box.id}
      aria-expanded={false}
      title={title}
      style={{ ...rectStyle(rect), borderLeftColor: accent }}
      onClick={(e) => onOpen(e.currentTarget)}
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
  onClose: (toggle: HTMLElement) => void;
}) {
  const count = nodesWord(box.nodeIds.length);
  return (
    <div
      className="rows-open"
      data-box-id={box.id}
      style={{ ...rectStyle(rect), borderLeftColor: accent }}
    >
      {closable ? (
        <button type="button" className="rows-open__header" aria-expanded onClick={(e) => onClose(e.currentTarget)}>
          <span>{count}</span> <span className="rows-open__close">close ▴</span>
        </button>
      ) : (
        <div className="rows-open__header">{count}</div>
      )}
    </div>
  );
}

// One node. Its name is the button that selects it, and a dormant node's ▶ is
// another button beside that one. A click anywhere else on the chip selects the
// node too; each button keeps its click to itself.
function NodeChip({ rect, node, role, onSelect, requestIdsOf, onRunError }: {
  rect: RowsChip;
  node: GraphNode;
  role: FocusRole;
  onSelect: (nodeId: string) => void;
  requestIdsOf: (nodeId: string) => RequestIdHolder;
  onRunError: RunErrorHandler;
}) {
  const look = nodeLookOf(node);
  // The look's colours are set per node as custom properties, which a focus
  // role class overrides.
  const colors = {
    '--chip-fill': look.fill,
    '--chip-border': look.border,
    ...(look.text ? { '--chip-text': look.text } : {}),
  } as CSSProperties;
  const select = () => onSelect(node.node_id);
  return (
    <div
      className={role ? `rows-chip rows-chip--${role}` : 'rows-chip'}
      data-node-id={node.node_id}
      title={look.title}
      style={{ ...rectStyle(rect), ...colors }}
      onClick={select}
    >
      {look.iconType && <NodeTypeIcon nodeType={look.iconType} />}
      {/* The name keeps its full text as its own title, since a dormant or
          unknown-external chip's title says what the node is. The button takes
          that title as its description, so a screen reader says it too. */}
      <button
        type="button"
        className="rows-chip__name"
        title={look.label}
        aria-description={look.title === look.label ? undefined : look.title}
        onClick={(e) => { e.stopPropagation(); select(); }}
      >
        {look.label}
      </button>
      {look.tag && <span className={`graph-node-chip graph-node-chip--${look.tag}`}>{look.tag}</span>}
      {look.runByHand && (
        <DormantRunButton nodeId={node.node_id} requestIds={requestIdsOf(node.node_id)} onRunError={onRunError} />
      )}
    </div>
  );
}
