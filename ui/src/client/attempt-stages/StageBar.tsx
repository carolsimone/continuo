import { partClass, type BarPart } from './stages';

// StageBar draws the parts of an attempt's or a task's time side by side, each as
// long as its share, in its system's colour: time that has no breakdown is a lighter
// green with an outline, a part of unknown length is hollow, and the part that goes on
// pulses. A part that took no time is not drawn. The bar's accessible name says every
// part, that one included.
export default function StageBar({ parts, width }: { parts: BarPart[]; width: string }) {
  return (
    <div
      className="stage-bar"
      role="img"
      aria-label={parts.map(p => p.text).join('; ')}
      style={{ width }}
    >
      {parts.filter(p => p.milliseconds > 0 || p.kind === 'unknown').map(p => (
        <span
          key={p.text}
          className={`stage-part ${partClass(p.kind)}${p.current ? ' stage-part--current' : ''}`}
          style={{ flexGrow: p.milliseconds }}
          title={p.text}
        />
      ))}
    </div>
  );
}
