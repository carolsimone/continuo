// PROTOTYPE — throwaway. Variant C, "Columns, arrows on focus": one column per
// switch count, each a stack of compact project boxes. No arrows are drawn
// until a box is pointed at or a node is picked; then only its own arrows show
// and everything else fades. A click opens a box into a list of its nodes.
import { useEffect, useMemo, useRef, useState } from 'react';
import type { GraphEdge, GraphNode } from '../../types';
import { buildBoxes, nodesWord, tableOf, type Box } from './graph-boxes.prototype';
import { Arrows, type Link } from './arrows.prototype';
import { NodeChip, focusSets } from './NodeChip.prototype';

interface VariantProps {
  nodes: GraphNode[];
  edges: GraphEdge[];
  colors: Map<string, string>;
  selectedNodeId: string | null;
  onNodeSelect: (id: string | null) => void;
  onState: (s: string) => void;
}

const uniq = (xs: string[]) => [...new Set(xs)].sort();

export default function VariantC({ nodes, edges, colors, selectedNodeId, onNodeSelect, onState }: VariantProps) {
  const bg = useMemo(() => buildBoxes(nodes, edges), [nodes, edges]);
  const byId = useMemo(() => new Map(nodes.map((n) => [n.node_id, n])), [nodes]);
  const flat = bg.cycle || bg.boxes.length <= 1;
  const [open, setOpen] = useState<Set<string>>(new Set());
  const [hover, setHover] = useState<string | null>(null);
  const [search, setSearch] = useState('');
  const wrapRef = useRef<HTMLDivElement>(null);
  const shownOpen = flat ? new Set(bg.boxes.map((b) => b.id)) : open;
  const boxById = useMemo(() => new Map(bg.boxes.map((b) => [b.id, b])), [bg]);

  useEffect(() => {
    setOpen((prev) => {
      const next = new Set([...prev].filter((b) => bg.boxes.some((x) => x.id === b)));
      const sel = selectedNodeId ? bg.boxOf.get(selectedNodeId) : undefined;
      if (sel) next.add(sel);
      return next.size === prev.size && [...next].every((b) => prev.has(b)) ? prev : next;
    });
  }, [bg, selectedNodeId]);

  const columns = useMemo(() => {
    const byCount = new Map<number, Box[]>();
    for (const b of bg.boxes) byCount.set(b.count, [...(byCount.get(b.count) ?? []), b]);
    return [...byCount.entries()].sort((a, b) => a[0] - b[0]).map(([, bs]) => bs);
  }, [bg]);

  const { nodeRole } = focusSets(edges, selectedNodeId);
  const end = (id: string) => {
    const b = bg.boxOf.get(id);
    return b && !shownOpen.has(b) ? b : id;
  };

  // What is in focus: the box pointed at, else the selected node.
  const links: Link[] = [];
  const lit = new Map<string, 'parent' | 'child'>();
  let caption = 'Point at a box to see what feeds it and what it feeds. Click it to see its nodes.';
  if (hover && boxById.has(hover)) {
    const ins = bg.boxEdges.filter((e) => e.to === hover).map((e) => e.from);
    const outs = bg.boxEdges.filter((e) => e.from === hover).map((e) => e.to);
    ins.forEach((b) => { lit.set(b, 'parent'); links.push({ from: b, to: hover, tone: 'parent' }); });
    outs.forEach((b) => { lit.set(b, 'child'); links.push({ from: hover, to: b, tone: 'child' }); });
    const name = (id: string) => boxById.get(id)?.project ?? tableOf(id);
    const box = boxById.get(hover)!;
    caption = `${box.project} · ${nodesWord(box.nodeIds.length)} · fed by ${uniq(ins.map(name)).join(', ') || 'nothing'} · feeds ${uniq(outs.map(name)).join(', ') || 'nothing'}`;
  } else if (selectedNodeId && byId.has(selectedNodeId)) {
    for (const e of edges) {
      if (e.to_node_id === selectedNodeId) {
        const from = end(e.from_node_id);
        lit.set(bg.boxOf.get(e.from_node_id) ?? e.from_node_id, 'parent');
        links.push({ from, to: selectedNodeId, tone: 'parent' });
      } else if (e.from_node_id === selectedNodeId) {
        const to = end(e.to_node_id);
        lit.set(bg.boxOf.get(e.to_node_id) ?? e.to_node_id, 'child');
        links.push({ from: selectedNodeId, to, tone: 'child' });
      }
    }
    caption = `${tableOf(selectedNodeId)} · reads ${links.filter((l) => l.tone === 'parent').length} · read by ${links.filter((l) => l.tone === 'child').length}`;
  }
  const focusOn = !!hover || !!selectedNodeId;
  const ownBox = selectedNodeId ? bg.boxOf.get(selectedNodeId) : undefined;
  const dedup = [...new Map(links.map((l) => [`${l.from}>${l.to}`, l])).values()];

  useEffect(() => {
    const sel = selectedNodeId ? ` · selected: ${tableOf(selectedNodeId)}` : '';
    const hv = hover ? ` · pointing at ${hover}` : '';
    onState(flat ? `${nodes.length} nodes, drawn plain${sel}` : `${bg.boxes.length} boxes in ${columns.length} columns · ${open.size} open${hv}${sel}`);
  }, [bg, columns.length, flat, hover, nodes.length, onState, open, selectedNodeId]);

  const toggle = (box: Box) => {
    if (flat) return;
    setOpen((prev) => {
      const next = new Set(prev);
      if (next.has(box.id)) {
        next.delete(box.id);
        if (selectedNodeId && bg.boxOf.get(selectedNodeId) === box.id) onNodeSelect(null);
      } else next.add(box.id);
      return next;
    });
  };

  const runSearch = (term: string) => {
    setSearch(term);
    if (!term.trim()) return onNodeSelect(null);
    const match = [...byId.keys()].sort().find((id) => id.toLowerCase().includes(term.toLowerCase()));
    if (!match) return;
    const b = bg.boxOf.get(match);
    if (b) setOpen((prev) => new Set([...prev, b]));
    onNodeSelect(match);
  };

  const fade = (id: string) => focusOn && id !== hover && id !== ownBox && !lit.has(id);

  return (
    <>
      <div className="graph-search-strip">
        <input className="graph-search-input" placeholder="Search nodes…" value={search} onChange={(e) => runSearch(e.target.value)} />
        {open.size > 0 && (
          <button type="button" className="btn btn--secondary" onClick={() => { setOpen(new Set()); onNodeSelect(null); }}>
            Close all
          </button>
        )}
      </div>
      <div className="protoC-caption">{caption}</div>
      <div className="protoC-scroll" onClick={() => onNodeSelect(null)}>
        <div className="protoC-cols" ref={wrapRef}>
          <Arrows containerRef={wrapRef} links={dedup} version={`${[...shownOpen].join(',')}|${hover}|${selectedNodeId}`} />
          {bg.plainIds.length > 0 && (
            <div className="protoC-col protoC-col--outside">
              <div className="protoC-col__title">read from outside</div>
              {bg.plainIds.map((id) => (
                <div key={id} className={fade(id) ? 'protoC-fade' : ''}>
                  <NodeChip node={byId.get(id)!} role={nodeRole(id)} onClick={() => onNodeSelect(id === selectedNodeId ? null : id)} />
                </div>
              ))}
            </div>
          )}
          {columns.map((col, i) => (
            <div key={i} className="protoC-col">
              {col.map((box) => {
                const accent = colors.get(box.project) ?? '#94a3b8';
                const isOpen = shownOpen.has(box.id);
                const tone = lit.get(box.id);
                return (
                  <div
                    key={box.id}
                    data-anchor={box.id}
                    className={`protoC-box ${isOpen ? 'protoC-box--open' : ''} ${tone ? `protoC-box--${tone}` : ''} ${fade(box.id) ? 'protoC-fade' : ''}`}
                    style={{ borderLeftColor: accent }}
                    onMouseEnter={() => setHover(box.id)}
                    onMouseLeave={() => setHover((h) => (h === box.id ? null : h))}
                    onClick={(e) => e.stopPropagation()}
                  >
                    <button type="button" className="protoC-box__header" onClick={() => toggle(box)}>
                      <span className="graph-project-vertex-dot" style={{ background: accent }} />
                      <span className="protoC-box__name">{box.project}</span>
                      <span className="graph-project-vertex-count">{box.nodeIds.length}</span>
                      {!flat && <span className="protoC-box__caret">{isOpen ? '▴' : '▾'}</span>}
                    </button>
                    {isOpen && (
                      <div className="protoC-box__list">
                        {box.nodeIds.map((n) => (
                          <NodeChip key={n} node={byId.get(n)!} role={nodeRole(n)} onClick={() => onNodeSelect(n === selectedNodeId ? null : n)} />
                        ))}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          ))}
        </div>
      </div>
    </>
  );
}
