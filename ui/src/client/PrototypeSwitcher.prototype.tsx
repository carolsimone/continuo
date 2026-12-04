// PROTOTYPE — throwaway. A floating bar that switches `?variant=` on the
// current route. Rendered only in the Vite dev server, never in a build.
import { useCallback, useEffect } from 'react';
import { useSearchParams } from 'react-router';

export const PROTOTYPE_ENABLED = Boolean((import.meta as unknown as { env?: { DEV?: boolean } }).env?.DEV);

export default function PrototypeSwitcher({
  variants,
  current,
  state,
}: {
  variants: { key: string; name: string }[];
  current: string;
  state: string;
}) {
  const [params, setParams] = useSearchParams();
  const index = Math.max(0, variants.findIndex((v) => v.key === current));
  const go = useCallback(
    (step: number) => {
      const next = variants[(index + step + variants.length) % variants.length];
      const p = new URLSearchParams(params);
      p.set('variant', next.key);
      setParams(p, { replace: true });
    },
    [index, params, setParams, variants],
  );

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null;
      if (t && (t.tagName === 'INPUT' || t.tagName === 'TEXTAREA' || t.isContentEditable)) return;
      if (e.key === 'ArrowLeft') go(-1);
      if (e.key === 'ArrowRight') go(1);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [go]);

  if (!PROTOTYPE_ENABLED) return null;
  const v = variants[index];
  return (
    <div className="proto-switcher" role="toolbar" aria-label="Prototype variants">
      <button type="button" onClick={() => go(-1)} aria-label="Previous variant">←</button>
      <div className="proto-switcher__label">
        <strong>{v.key}</strong> {v.name}
        <div className="proto-switcher__state">{state}</div>
      </div>
      <button type="button" onClick={() => go(1)} aria-label="Next variant">→</button>
    </div>
  );
}
