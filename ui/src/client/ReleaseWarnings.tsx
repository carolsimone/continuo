import type { ReleaseWarning } from './types';

// ReleaseWarnings lists the release check warnings of a release, or of a fix's
// release check, in one warning strip: each node with one sentence that says
// what may fail a later run of it and what to do. A long list scrolls inside
// the strip. It draws nothing when there is none.
export default function ReleaseWarnings({ warnings = [] }: { warnings?: ReleaseWarning[] }) {
  if (warnings.length === 0) return null;
  return (
    <div className="info-strip info-strip--warning info-strip--list">
      <span className="info-strip__icon">⚠</span>
      <div className="info-strip__body">
        <div>
          {warnings.length === 1
            ? '1 release check warning. It does not stop the release.'
            : `${warnings.length} release check warnings. They do not stop the release.`}
        </div>
        <ul className="info-strip__list">
          {warnings.map((w) => (
            <li key={`${w.node_id} ${w.message}`}>
              <span className="info-strip__id">{w.node_id}</span>
              {w.message}
            </li>
          ))}
        </ul>
      </div>
    </div>
  );
}
