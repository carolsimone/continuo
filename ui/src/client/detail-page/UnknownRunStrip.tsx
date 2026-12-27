// The strip shown in place of a run that run-controller does not have, with the way back to
// the latest run when the address names the unknown one.
export default function UnknownRunStrip({ runId, onReturn }: { runId: string; onReturn: (() => void) | undefined }) {
  return (
    <div className="info-strip info-strip--error" role="status">
      <span className="info-strip__icon" aria-hidden="true">⚠</span>
      <span>Run {runId} could not be opened: continuo has no such run.</span>
      {onReturn && (
        <button type="button" className="btn btn--secondary info-strip__action" onClick={onReturn}>
          Back to latest run
        </button>
      )}
    </div>
  );
}
