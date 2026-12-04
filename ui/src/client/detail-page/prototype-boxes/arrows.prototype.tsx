// PROTOTYPE — throwaway. Draws arrows between elements of a container that
// carry `data-anchor="<id>"`, measured after layout. Used by variants B and C.
import { useEffect, useState, type RefObject } from 'react';

export type Tone = 'base' | 'parent' | 'child' | 'dim';
export interface Link { from: string; to: string; tone: Tone }

const STROKE: Record<Tone, string> = { base: '#cbd5e1', parent: '#818cf8', child: '#4ade80', dim: '#e5e7eb' };

export function Arrows({ containerRef, links, version }: { containerRef: RefObject<HTMLElement | null>; links: Link[]; version: string }) {
  const [paths, setPaths] = useState<{ d: string; tone: Tone; key: string }[]>([]);
  const [size, setSize] = useState({ w: 0, h: 0 });
  const linkKey = links.map((l) => `${l.from}>${l.to}:${l.tone}`).join('|');

  // Runs after the parent's ref is attached (a child's layout effect runs before it).
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const compute = () => {
      const base = el.getBoundingClientRect();
      const find = (id: string) => el.querySelector(`[data-anchor="${CSS.escape(id)}"]`) as HTMLElement | null;
      const out: { d: string; tone: Tone; key: string }[] = [];
      for (const l of links) {
        const a = find(l.from);
        const b = find(l.to);
        if (!a || !b) continue;
        const ra = a.getBoundingClientRect();
        const rb = b.getBoundingClientRect();
        let d: string;
        if (rb.left - ra.right >= 16) {
          const x1 = ra.right - base.left;
          const y1 = ra.top + ra.height / 2 - base.top;
          const x2 = rb.left - base.left - 2;
          const y2 = rb.top + rb.height / 2 - base.top;
          const dx = Math.max(28, (x2 - x1) / 2);
          d = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
        } else {
          const down = rb.top > ra.top;
          const x1 = ra.left + ra.width / 2 - base.left;
          const y1 = (down ? ra.bottom : ra.top) - base.top;
          const x2 = rb.left + rb.width / 2 - base.left;
          const y2 = (down ? rb.top - 2 : rb.bottom + 2) - base.top;
          const dy = Math.max(20, Math.abs(y2 - y1) / 2) * (down ? 1 : -1);
          d = `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`;
        }
        out.push({ d, tone: l.tone, key: `${l.from}>${l.to}` });
      }
      setPaths(out);
      setSize({ w: el.scrollWidth, h: el.scrollHeight });
    };
    const raf = requestAnimationFrame(compute);
    const ro = new ResizeObserver(() => requestAnimationFrame(compute));
    ro.observe(el);
    return () => { cancelAnimationFrame(raf); ro.disconnect(); };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [containerRef, linkKey, version]);

  return (
    <svg className="proto-arrows" width={size.w} height={size.h} aria-hidden="true">
      <defs>
        {(Object.keys(STROKE) as Tone[]).map((t) => (
          <marker key={t} id={`proto-arrow-${t}`} viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
            <path d="M 0 0 L 10 5 L 0 10 z" fill={STROKE[t]} />
          </marker>
        ))}
      </defs>
      {paths.map((p) => (
        <path
          key={p.key}
          d={p.d}
          fill="none"
          stroke={STROKE[p.tone]}
          strokeWidth={p.tone === 'parent' || p.tone === 'child' ? 2 : 1.5}
          markerEnd={`url(#proto-arrow-${p.tone})`}
        />
      ))}
    </svg>
  );
}
