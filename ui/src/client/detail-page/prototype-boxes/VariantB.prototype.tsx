// PROTOTYPE — throwaway. Variant B, "Project rows": one row per project and
// one column per switch count, like a timeline. A project's stretches sit on
// one line; a closed box previews its first nodes; a click opens it in its cell.
import { useEffect, useMemo, useRef, useState } from 'react';
import type { GraphEdge, GraphNode } from '../../types';
import { buildBoxes, depthInBox, nodesWord, tableOf, type Box } from './graph-boxes.prototype';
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

export default function VariantB({ nodes, edges, colors, selectedNodeId, onNodeSelect, onState }: VariantProps) {
  const bg = useMemo(() => buildBoxes(nodes, edges), [nodes, edges]);
  const byId = useMemo(() => new Map(nodes.map((n) => [n.node_id, n])), [nodes]);
  const flat = bg.cycle || bg.boxes.length <= 1;
  const [open, setOpen] = useState<Set<string>>(new Set());
  const [search, setSearch] = useState('');
  const gridRef = useRef<HTMLDivElement>(null);
  const shownOpen = flat ? new Set(bg.boxes.map((b) => b.id)) : open;

  useEffect(() => {
    setOpen((prev) => {
      const next = new Set([...prev].filter((b) => bg.boxes.some((x) => x.id === b)));
      const sel = selectedNodeId ? bg.boxOf.get(selectedNodeId) : undefined;
      if (sel) next.add(sel);
      return next.size === prev.size && [...next].every((b) => prev.has(b)) ? prev : next;
    });
  }, [bg, selectedNodeId]);

  const columns = Math.max(1, ...bg.boxes.map((b) => b.count + 1));
  const rows = useMemo(() => {
    const first = new Map<string, number>();
    for (const b of bg.boxes) first.set(b.project, Math.min(first.get(b.project) ?? Infinity, b.count));
    return [...first.entries()].sort((a, b) => a[1] - b[1] || a[0].localeCompare(b[0])).map(([p]) => p);
  }, [bg]);
  const hasOutside = bg.plainIds.length > 0;
  const rowOf = (p: string) => rows.indexOf(p) + (hasOutside ? 2 : 1);

  const { nodeRole, groupRole } = focusSets(edges, selectedNodeId);
  const end = (id: string) => {
    const b = bg.boxOf.get(id);
    return b && !shownOpen.has(b) ? b : id;
  };
  const links: Link[] = [];
  const seen = new Set<string>();
  for (const e of edges) {
    if (!byId.has(e.from_node_id) || !byId.has(e.to_node_id)) continue;
    const from = end(e.from_node_id);
    const to = end(e.to_node_id);
    if (from === to || seen.has(`${from}>${to}`)) continue;
    seen.add(`${from}>${to}`);
    const tone = !selectedNodeId ? 'base' : to === selectedNodeId ? 'parent' : from === selectedNodeId ? 'child' : 'dim';
    links.push({ from, to, tone });
  }

  useEffect(() => {
    const sel = selectedNodeId ? ` · selected: ${tableOf(selectedNodeId)}` : '';
    onState(flat ? `${nodes.length} nodes, drawn plain${sel}` : `${bg.boxes.length} boxes in ${rows.length} rows · ${open.size} open${sel}`);
  }, [bg, flat, nodes.length, onState, open, rows.length, selectedNodeId]);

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
    setTimeout(() => gridRef.current?.querySelector(`[data-anchor="${CSS.escape(match)}"]`)?.scrollIntoView({ block: 'center', inline: 'center', behavior: 'smooth' }), 50);
  };

  return (
    <>
      <div className="graph-search-strip">
        <input className="graph-search-input" placeholder="Search nodes…" value={search} onChange={(e) => runSearch(e.target.value)} />
        {open.size > 0 && (
          <button type="button" className="btn btn--secondary" onClick={() => { setOpen(new Set()); onNodeSelect(null); }}>
            Reset layout
          </button>
        )}
      </div>
      <div className="protoB-scroll">
        <div
          className="protoB-grid"
          ref={gridRef}
          style={{ gridTemplateColumns: `110px repeat(${columns}, minmax(150px, max-content))` }}
          onClick={() => onNodeSelect(null)}
        >
          <Arrows containerRef={gridRef} links={links} version={`${[...shownOpen].join(',')}|${selectedNodeId}`} />
          {Array.from({ length: columns }, (_, c) => (
            <div key={`band-${c}`} className={`protoB-band ${c % 2 ? 'protoB-band--alt' : ''}`} style={{ gridColumn: c + 2, gridRow: `1 / ${rows.length + (hasOutside ? 2 : 1)}` }} />
          ))}
          {hasOutside && (
            <>
              <div className="protoB-rowlabel protoB-rowlabel--outside" style={{ gridRow: 1, gridColumn: 1 }}>read from outside</div>
              <div className="protoB-cell protoB-cell--outside" style={{ gridRow: 1, gridColumn: 2 }}>
                {bg.plainIds.map((id) => (
                  <NodeChip key={id} node={byId.get(id)!} role={nodeRole(id)} onClick={() => onNodeSelect(id === selectedNodeId ? null : id)} />
                ))}
              </div>
            </>
          )}
          {rows.map((p) => (
            <div key={`label-${p}`} className="protoB-rowlabel" style={{ gridRow: rowOf(p), gridColumn: 1 }}>
              <span className="graph-project-vertex-dot" style={{ background: colors.get(p) ?? '#94a3b8' }} />
              {p}
            </div>
          ))}
          {bg.boxes.map((box) => {
            const accent = colors.get(box.project) ?? '#94a3b8';
            const isOpen = shownOpen.has(box.id);
            const role = groupRole(box.nodeIds);
            if (!isOpen) {
              const names = box.nodeIds.map(tableOf);
              return (
                <button
                  key={box.id}
                  type="button"
                  data-anchor={box.id}
                  className={`protoB-box ${role ? `protoB-box--${role}` : ''}`}
                  style={{ gridRow: rowOf(box.project), gridColumn: box.count + 2, borderLeftColor: accent }}
                  onClick={(e) => { e.stopPropagation(); toggle(box); }}
                  title={[...names].sort().join('\n')}
                >
                  <span className="protoB-box__count">{nodesWord(names.length)}</span>
                  <span className="protoB-box__preview">{names.slice(0, 2).join(', ')}</span>
                  {names.length > 2 && <span className="protoB-box__more">+{names.length - 2} more</span>}
                </button>
              );
            }
            const depth = depthInBox(box, edges);
            const cols: string[][] = [];
            for (const n of box.nodeIds) (cols[depth.get(n)!] ??= []).push(n);
            return (
              <div
                key={box.id}
                className="protoB-open"
                style={{ gridRow: rowOf(box.project), gridColumn: box.count + 2, borderLeftColor: accent }}
                onClick={(e) => e.stopPropagation()}
              >
                <button type="button" className="protoB-open__header" onClick={() => toggle(box)} disabled={flat}>
                  {nodesWord(box.nodeIds.length)} {!flat && <span className="protoA-frame__close">close ▴</span>}
                </button>
                <div className="protoB-open__body">
                  {cols.map((col, i) => (
                    <div key={i} className="protoB-open__col">
                      {col.map((n) => (
                        <NodeChip key={n} node={byId.get(n)!} role={nodeRole(n)} onClick={() => onNodeSelect(n === selectedNodeId ? null : n)} />
                      ))}
                    </div>
                  ))}
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </>
  );
}
