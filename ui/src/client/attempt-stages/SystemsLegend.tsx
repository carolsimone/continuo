import {
  formatMilliseconds, hasUnknown, partClass, splitParts, type PartKind, type RuntimeName, type TimeSplit,
} from './stages';

// SystemName is the name of a system, or of other time a bar shows, beside the swatch of
// its colour, and its time when it is given one.
export function SystemName({ kind, name, time, title }: {
  kind: PartKind;
  name: string;
  time?: string;
  title?: string;
}) {
  return (
    <span className="system-name" title={title}>
      <span className={`system-swatch ${partClass(kind)}`} aria-hidden="true" />
      {name}{time && <b>{` ${time}`}</b>}
    </span>
  );
}

// SystemsLegend says which colour is which part of split, and which is the unknown time when
// split has some. times adds how much of split each took.
export default function SystemsLegend({ split, runtime, times = false }: {
  split: TimeSplit;
  runtime: RuntimeName;
  times?: boolean;
}) {
  const { noBreakdown, unknown } = split;
  const whyOnePart = `${runtime} and warehouse time together: `
    + (noBreakdown?.yet ? 'how it splits is told when the attempt ends' : 'nobody told how it splits');
  return (
    <div className="systems-legend">
      {splitParts(split, runtime).map(({ kind, name, time }) => (
        <SystemName
          key={kind}
          kind={kind}
          name={name}
          time={times ? time ?? '—' : undefined}
          title={kind === 'no breakdown' ? whyOnePart : undefined}
        />
      ))}
      {hasUnknown(split) && (
        <SystemName kind="unknown" name="unknown" time={times && unknown > 0 ? formatMilliseconds(unknown) : undefined} />
      )}
    </div>
  );
}
