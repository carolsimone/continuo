import { useEffect, useState } from 'react';
import { fetchFullRefreshPreview, planSteps, type PlanStep } from './full-refresh-plan';

interface Props {
  fqn: string;
  // The node, which the dialog previews the full refresh of.
  project: string;
  schema: string;
  table: string;
  // The run whose release the full refresh rebuilds from; absent for the latest.
  sourceRunId?: string | null;
  // Describes the past release being rebuilt; absent when the latest version runs.
  source?: string;
  // True for a seed: its full refresh also rebuilds the views that read it.
  seed?: boolean;
  // The objects the seed's last load stopped on (lowercased schema.name); each
  // is offered as one the load may drop. Absent or empty offers none.
  objects?: string[];
  // Called with the objects the operator ticked, in the order of `objects`.
  onConfirm: (acknowledged: string[]) => void;
  onClose: () => void;
}

type Plan = { state: 'loading' } | { state: 'failed' } | { state: 'ready'; steps: PlanStep[] };

// PLAN_READ_LIMIT_MS is how long the dialog waits for the plan before it gives
// up and lets the operator confirm without it.
const PLAN_READ_LIMIT_MS = 10_000;

// FullRefreshConfirmDialog guards a full refresh: the node's production table
// is dropped and built again. It shows the plan run-controller would make, as
// numbered steps, before the operator confirms: Full refresh is disabled while
// the plan loads, and a plan it cannot read, or that takes longer than
// PLAN_READ_LIMIT_MS, never blocks the confirmation. For a seed whose last load stopped on objects it
// would have dropped, it lists them so the operator can tick the ones this
// refresh may drop.
export default function FullRefreshConfirmDialog({ fqn, project, schema, table, sourceRunId, source, seed, objects, onConfirm, onClose }: Props) {
  const listed = Array.from(new Set(objects ?? []));
  const [ticked, setTicked] = useState<ReadonlySet<string>>(new Set());
  const [plan, setPlan] = useState<Plan>({ state: 'loading' });
  const toggle = (name: string) => setTicked(prev => {
    const next = new Set(prev);
    if (!next.delete(name)) next.add(name);
    return next;
  });
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose(); };
    document.addEventListener('keydown', onKey);
    return () => document.removeEventListener('keydown', onKey);
  }, [onClose]);
  useEffect(() => {
    let current = true;
    const read = new AbortController();
    const limit = setTimeout(() => read.abort(), PLAN_READ_LIMIT_MS);
    setPlan({ state: 'loading' });
    fetchFullRefreshPreview(project, schema, table, sourceRunId, read.signal)
      .then(preview => { if (current) setPlan({ state: 'ready', steps: planSteps(preview, schema, table) }); })
      .catch(() => { if (current) setPlan({ state: 'failed' }); })
      .finally(() => clearTimeout(limit));
    return () => {
      current = false;
      clearTimeout(limit);
      read.abort();
    };
  }, [project, schema, table, sourceRunId]);

  return (
    <div className="dialog-overlay" onClick={onClose}>
      <div
        className={listed.length > 0 || plan.state === 'ready' ? 'dialog dialog--wide' : 'dialog'}
        role="dialog"
        aria-modal="true"
        aria-labelledby="full-refresh-dialog-title"
        onClick={e => e.stopPropagation()}
      >
        <h2 className="dialog-title" id="full-refresh-dialog-title">Full refresh {fqn}?</h2>
        {plan.state === 'ready' ? (
          <ol className="full-refresh-steps" aria-label="What this full refresh does">
            {plan.steps.map(step => (
              <li key={step.text}>
                {step.text}
                {step.detail && <span className="full-refresh-steps__detail">{step.detail}</span>}
              </li>
            ))}
          </ol>
        ) : (
          <>
            <p className="dialog-subtitle">
              {seed
                ? 'The table is dropped and the CSV loaded into a new one, and the continuo views that read it are rebuilt in the same run.'
                : 'The table is dropped and built again from scratch. Only this node runs. Views that select from it may be missing or stale until their own models run again.'}
            </p>
            {plan.state === 'loading'
              ? <p className="dialog-subtitle">Reading the plan…</p>
              : (
                <div className="info-strip info-strip--warning">
                  <span className="info-strip__icon">⚠</span>
                  continuo could not read the plan of this full refresh. You can still confirm it.
                </div>
              )}
          </>
        )}
        {source && <p className="dialog-subtitle">{source}</p>}
        {listed.length > 0 && (
          <>
            <div className="info-strip info-strip--warning">
              <span className="info-strip__icon">⚠</span>
              The last load of this seed stopped because these objects read it and no run rebuilds
              them. Tick the ones this refresh may drop.
            </div>
            {listed.map((name, i) => (
              <label className="rerun-mode-option" key={name}>
                <input
                  type="checkbox"
                  checked={ticked.has(name)}
                  aria-labelledby={`full-refresh-object-${i}`}
                  onChange={() => toggle(name)}
                />
                <span className="rerun-mode-option__title" id={`full-refresh-object-${i}`}>{name}</span>
                <span className="rerun-mode-option__desc">Reads this seed. Tick it to let the load drop it.</span>
              </label>
            ))}
          </>
        )}
        <div className="dialog-actions">
          <button type="button" className="btn btn--secondary" onClick={onClose} autoFocus>Cancel</button>
          {/* Confirming stays possible after a refusal: the plan is read when the
              dialog opens and can be stale (a source run that has just ended),
              and the start answers with its own refusal if it still holds. */}
          <button
            type="button"
            className="btn btn--danger"
            disabled={plan.state === 'loading'}
            onClick={() => onConfirm(listed.filter(name => ticked.has(name)))}
          >
            Full refresh
          </button>
        </div>
      </div>
    </div>
  );
}
