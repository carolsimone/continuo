import {
  hasUnknown, partClass, splitParts, unknownAmount, type PartKind, type RuntimeName, type TimeSplit, type TimeStyle,
} from './stages';

// SystemName is the name of a system, or of other time a bar shows, beside the swatch of
// its colour, and its time when it is given one. With a share the share stands out, and the
// time comes after it.
export function SystemName({ kind, name, time, share, title }: {
  kind: PartKind;
  name: string;
  time?: string | null;
  share?: string | null;
  title?: string;
}) {
  return (
    <span className="system-name" title={title}>
      <span className={`system-swatch ${partClass(kind)}`} aria-hidden="true" />
      {name}{(share || time) && <b>{` ${share || time}`}</b>}
      {share && <span className="system-name__time">{` · ${time}`}</span>}
    </span>
  );
}

// SystemsLegend says which colour is which part of split, and which is the unknown time when
// split has some. times adds how much of split each took, written in that style.
export default function SystemsLegend({ split, runtime, times }: {
  split: TimeSplit;
  runtime: RuntimeName;
  times?: TimeStyle;
}) {
  const whyOnePart = `${runtime} and warehouse time together: `
    + (split.noBreakdown?.yet ? 'how it splits is not known yet' : 'nobody told how it splits');
  return (
    <div className="systems-legend">
      {splitParts(split, runtime, times).map(({ kind, name, time, share }) => (
        <SystemName
          key={kind}
          kind={kind}
          name={name}
          time={times && (time ?? '—')}
          share={times && share}
          title={kind === 'no breakdown' ? whyOnePart : undefined}
        />
      ))}
      {hasUnknown(split) && (
        <SystemName kind="unknown" name="unknown" {...(times && unknownAmount(split, times))} />
      )}
    </div>
  );
}
