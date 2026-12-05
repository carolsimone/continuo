// PROTOTYPE — throwaway. A floating bar that switches several independent
// URL search params on the current route, one row per question. Rendered only
// in the Vite dev server, never in a build.
import { useCallback, useEffect } from 'react';
import { useSearchParams } from 'react-router';

export const PROTOTYPE_ENABLED = Boolean((import.meta as unknown as { env?: { DEV?: boolean } }).env?.DEV);

export interface ProtoAxis {
  param: string;
  title: string;
  // Keys that cycle this axis back and forth.
  keys: [string, string];
  options: { key: string; name: string }[];
}

export function useAxis(axis: ProtoAxis): string {
  const [params] = useSearchParams();
  const v = params.get(axis.param);
  return PROTOTYPE_ENABLED && v && axis.options.some((o) => o.key === v) ? v : axis.options[0].key;
}

export default function PrototypeAxes({ axes, state }: { axes: ProtoAxis[]; state?: string }) {
  const [params, setParams] = useSearchParams();
  const current = (a: ProtoAxis) => {
    const v = params.get(a.param);
    return a.options.some((o) => o.key === v) ? v! : a.options[0].key;
  };
  const go = useCallback(
    (a: ProtoAxis, step: number) => {
      const i = Math.max(0, a.options.findIndex((o) => o.key === (params.get(a.param) ?? a.options[0].key)));
      const next = a.options[(i + step + a.options.length) % a.options.length];
      const p = new URLSearchParams(params);
      p.set(a.param, next.key);
      setParams(p, { replace: true });
    },
    [params, setParams],
  );

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null;
      if (t && (t.tagName === 'INPUT' || t.tagName === 'TEXTAREA' || t.isContentEditable)) return;
      for (const a of axes) {
        if (e.key === a.keys[0]) go(a, -1);
        if (e.key === a.keys[1]) go(a, 1);
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [axes, go]);

  if (!PROTOTYPE_ENABLED) return null;
  return (
    <div className="proto-axes" role="toolbar" aria-label="Prototype variants">
      {axes.map((a) => {
        const key = current(a);
        const opt = a.options.find((o) => o.key === key)!;
        return (
          <div key={a.param} className="proto-axes__row">
            <span className="proto-axes__title">{a.title}</span>
            <button type="button" onClick={() => go(a, -1)} aria-label={`Previous ${a.title}`}>←</button>
            <span className="proto-axes__label"><strong>{key}</strong> {opt.name}</span>
            <button type="button" onClick={() => go(a, 1)} aria-label={`Next ${a.title}`}>→</button>
            <kbd>{a.keys.map((k) => k.replace('ArrowLeft', '←').replace('ArrowRight', '→')).join(' ')}</kbd>
          </div>
        );
      })}
      {state && <div className="proto-axes__state">{state}</div>}
    </div>
  );
}
